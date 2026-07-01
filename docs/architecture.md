# Decisiones de arquitectura

Este documento explica el porqué detrás del diseño del pipeline, las alternativas que se consideraron y los criterios que llevaron a cada elección. La idea es dejar claro no solo qué se construyó, sino por qué.

## Visión general

El pipeline sigue un patrón de ingesta desacoplado: un orquestador (Airflow) que decide cuándo y qué procesar, y un ejecutor serverless (Lambda) que hace la descarga y la carga. Los datos aterrizan crudos en S3 con particionado Hive, listos para una capa analítica posterior.

```
Airflow (orquesta)  -->  Lambda (ejecuta)  -->  S3 (almacena, capa landing)
```

## Decisión 1: Lambda como ejecutor, no Airflow

**Elección**: Airflow solo invoca; la Lambda descarga y sube.

**Alternativas consideradas**:

- **Hacer la descarga y subida dentro de un task de Airflow** (por ejemplo con `PythonOperator`). Habría concentrado toda la lógica en un solo lugar, pero acopla el trabajo pesado al worker de Airflow: el ancho de banda, la memoria y el disco de la descarga pasan a ser problema del cluster de orquestación. En un Airflow local con Docker esto compite por recursos con el propio scheduler.
- **Un contenedor dedicado (ECS/Fargate) disparado por Airflow**. Más potente para cargas grandes, pero más complejo de operar y desplegar para el alcance de este proyecto.

**Por qué Lambda**:

- Mantiene el orquestador ligero: Airflow hace lo que hace bien, coordinar, y nada más.
- Serverless: no hay servidor que mantener, escala por invocación y el costo es por uso.
- El trabajo de ingesta es corto y episódico (una vez al mes por dataset), un perfil que encaja bien con Lambda.

**Trade-off**: Lambda tiene límites (timeout máximo de 15 minutos, disco efímero acotado). Se mitigan con streaming de la subida (ver Decisión 3) y quedan cómodamente dentro del rango para archivos parquet mensuales.

## Decisión 2: particionado Hive en la capa landing

**Elección**: `landing/{dataset}/year=YYYY/month=MM/`.

**Alternativas consideradas**:

- **Sin particiones, todo bajo un prefijo plano** (`landing/{dataset}/archivo_YYYY_MM.parquet`). Más simple de escribir, pero obliga a escanear todo el dataset en cada consulta y no lo entienden los motores como partición.
- **Particionar solo por fecha completa** (`date=YYYY-MM-DD`). Innecesario, ya que la granularidad de la fuente es mensual; añadiría particiones vacías o redundantes.

**Por qué year/month estilo Hive**:

- Es la convención que Athena, Glue, Spark y Trino reconocen de forma nativa, lo que habilita descubrimiento automático de particiones y partition pruning.
- La granularidad mensual coincide con la cadencia de publicación de la TLC, así que cada partición mapea uno a uno con un archivo fuente.
- Separar por `{dataset}` en el primer nivel mantiene los cuatro datasets aislados.

## Decisión 3: streaming con upload_fileobj

**Elección**: subir a S3 con `upload_fileobj` (multipart, streaming) en lugar de descargar a `/tmp` y luego subir.

**Por qué**:

- Evita materializar el parquet completo en el disco efímero de la Lambda, que es limitado.
- El multipart upload es más robusto para archivos grandes.
- Reduce el pico de uso de memoria y disco, dejando margen dentro de los límites de Lambda.

**Consecuencia en IAM**: la política incluye `s3:AbortMultipartUpload` y `s3:ListMultipartUploadParts` además de `s3:PutObject`, precisamente porque la subida es multipart y no un PUT simple.

## Decisión 4: dos DAGs, del simple al paralelo

**Elección**: mantener un DAG simple de un solo dataset y otro paralelo multi-dataset.

**Por qué conservar ambos**:

- El DAG simple (`ingest_tlc_yellow_tripdata`) documenta el patrón mínimo de invocación, fácil de leer y de usar como plantilla.
- El DAG multi-dataset (`ingest_tlc_multi_dataset`) muestra el patrón productivo: generación dinámica de tasks y paralelismo.

**Generación dinámica de tasks**: en el DAG multi-dataset las tasks se crean recorriendo la lista `DATASETS` en un bucle, no escribiéndolas a mano. Agregar un dataset es agregar un string. Esto evita duplicación y errores de copiar y pegar.

**TaskGroup**: agrupa las tasks paralelas en un bloque colapsable en la UI. Es organización visual y lógica; no cambia la ejecución, pero hace el grafo legible cuando hay muchas tasks.

**EmptyOperator (start / end)**: tasks marcadoras sin trabajo real que delimitan el flujo (`start >> ingest_group >> end`). Sirven como anclas estables para dependencias; si mañana se agrega una fase previa o posterior, se engancha a `start` o `end` sin tocar el grupo.

## Decisión 5: catchup y backfill controlado

**Elección**: `catchup=True` con `max_active_runs=1`.

**Por qué**:

- `catchup=True` con un `start_date` en el pasado permite reconstruir el histórico automáticamente al despausar el DAG: Airflow encola una ejecución por cada mes transcurrido.
- `max_active_runs=1` fuerza a que esas ejecuciones corran de a una, de forma ordenada, en vez de disparar decenas de invocaciones simultáneas a la Lambda. Esto es el backfill controlado.

**Alternativa**: `catchup=False` y disparar meses manualmente. Válido si no se quiere reprocesar el histórico, pero pierde la reconstrucción automática.

## Decisión 6: max_active_runs vs max_active_tasks

Dos palancas de paralelismo que operan en niveles distintos:

- **`max_active_runs`**: cuántas ejecuciones del DAG (meses) corren a la vez. Controla el paralelismo entre runs.
- **`max_active_tasks`**: cuántas tasks corren a la vez dentro de una misma ejecución. Controla el paralelismo entre datasets dentro de un mes.

En el DAG multi-dataset la combinación es `max_active_runs=1` y `max_active_tasks=4`: se procesa un mes a la vez, pero dentro de ese mes los cuatro datasets se ingestan en paralelo. El resultado es un backfill secuencial mes a mes que, dentro de cada mes, aprovecha el paralelismo de los workers de Celery.

## Infraestructura de Airflow: CeleryExecutor

**Elección**: CeleryExecutor con PostgreSQL y Redis.

**Por qué no LocalExecutor o SequentialExecutor**:

- `SequentialExecutor` no permite paralelismo, lo que anularía el diseño del DAG multi-dataset.
- `LocalExecutor` permite paralelismo en un solo nodo y sería suficiente para local, pero CeleryExecutor refleja mejor una topología real de producción (scheduler, broker, workers separados) y es el que trae el docker-compose oficial de Airflow.

**Trade-off**: CeleryExecutor tiene más piezas móviles (Redis como broker, workers) y consume más recursos que LocalExecutor. Para un entorno local de portfolio el costo es asumible y el valor didáctico es mayor.

## Posibles siguientes pasos

Ideas fuera del alcance actual, pero coherentes con el diseño:

- Capa de transformación (raw -> curated) con Glue o Spark, escribiendo parquet limpio y tipado.
- Catálogo con AWS Glue Data Catalog y consulta con Athena sobre la capa landing.
- Validaciones de calidad de datos (por ejemplo con Great Expectations) como tasks posteriores a la ingesta.
- Alertas de fallo (Airflow ya tiene los hooks `email_on_failure`, hoy desactivados) hacia Slack o email.
- Mover el despliegue de la Lambda y el bucket a infraestructura como código (Terraform o AWS CDK).
