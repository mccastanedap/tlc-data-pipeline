# Airflow local (Docker Compose)

Orquestación del pipeline de ingesta TLC con Apache Airflow, corriendo en local sobre Docker Compose. Airflow programa las ejecuciones mensuales e invoca la Lambda `Lambda-Latam-Engineer`; no ejecuta la lógica de descarga y carga.

## Stack

El `docker-compose.yaml` levanta un cluster de Airflow 2.10.5 con:

- **CeleryExecutor**: las tasks se ejecutan en workers independientes, lo que permite paralelismo real (necesario para el DAG multi-dataset).
- **PostgreSQL 13**: metadata database de Airflow (estado de DAGs, tasks, XComs, conexiones).
- **Redis 7.2**: broker de mensajes de Celery, hace de cola entre el scheduler y los workers.
- Servicios de Airflow: `webserver`, `scheduler`, `worker`, `triggerer` y un `airflow-init` de arranque.

El proveedor `apache-airflow-providers-amazon` se instala vía `_PIP_ADDITIONAL_REQUIREMENTS`, lo que habilita el `LambdaInvokeFunctionOperator`.

## Requisitos previos

- Docker y Docker Compose instalados.
- Al menos 4 GB de memoria asignados a Docker (el `airflow-init` lo verifica y avisa si falta).
- Credenciales de AWS con permiso para invocar la Lambda.

## Puesta en marcha

Desde esta carpeta (`airflow/`):

```bash
# 1. Crear el archivo de variables de entorno a partir de la plantilla
cp .env.example .env

# 2. Editar .env y colocar tus credenciales reales de AWS
#    (AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY)

# 3. Inicializar la metadata database y crear el usuario admin
docker compose up airflow-init

# 4. Levantar el resto de los servicios en segundo plano
docker compose up -d
```

Cuando todos los contenedores estén sanos, la interfaz web queda en:

```
http://localhost:8080
```

Usuario y contraseña por defecto: `airflow` / `airflow`.

Para detener el stack:

```bash
docker compose down
```

Para eliminar también los volúmenes (borra la metadata database y reinicia desde cero):

```bash
docker compose down -v
```

## Configuración de la conexión AWS

Los DAGs usan la conexión `aws_default`. Con las variables `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` y `AWS_DEFAULT_REGION` presentes en el entorno de los contenedores (inyectadas desde el `.env`), el provider de Amazon resuelve las credenciales automáticamente, así que no hace falta configurar la conexión a mano en la UI. Si prefieres definirla explícitamente, ve a Admin > Connections y crea una conexión de tipo Amazon Web Services con esas credenciales.

## DAGs disponibles

### `ingest_tlc_yellow.py` -> DAG `ingest_tlc_yellow_tripdata`

Caso base. Una sola task (`LambdaInvokeFunctionOperator`) que cada mes invoca la Lambda para el dataset `yellow_tripdata`. Útil para entender el patrón mínimo de invocación.

Puntos técnicos:

- `schedule="@monthly"`: se dispara al inicio de cada mes.
- `catchup=True`: al activarse, Airflow genera ejecuciones para todos los intervalos entre `start_date` y hoy (backfill del histórico).
- `max_active_runs=1`: solo una ejecución del DAG a la vez, evita saturar la Lambda durante un backfill.
- Plantilla Jinja en el payload: `{{ data_interval_start.strftime('%Y-%m') }}` inyecta el mes del intervalo que se está procesando.

### `ingest_tlc_multi_dataset.py` -> DAG `ingest_tlc_multi_dataset`

Versión paralela. Ingesta los 4 datasets en simultáneo cada mes.

Puntos técnicos:

- **Generación dinámica de tasks**: recorre la lista `DATASETS` en un bucle y crea una task por dataset, en lugar de escribirlas a mano. Agregar un dataset nuevo es agregar un string a la lista.
- **TaskGroup** (`ingest_datasets`): agrupa las tasks paralelas para que en la UI se vean como un bloque colapsable y ordenado.
- **EmptyOperator** (`start` y `end`): tasks marcadoras que delimitan el flujo (`start >> ingest_group >> end`), útiles como puntos de anclaje para dependencias.
- `max_active_tasks=4`: permite hasta 4 tasks corriendo a la vez dentro de una misma ejecución, de modo que los 4 datasets se procesen en paralelo.

## catchup y backfill

Con `catchup=True` y un `start_date` en el pasado, al despausar el DAG Airflow encolará una ejecución por cada mes transcurrido desde `start_date`. Combinado con `max_active_runs=1`, esas ejecuciones se procesan de forma ordenada y secuencial, lo que da un backfill del histórico controlado sin disparar decenas de invocaciones simultáneas a la Lambda.

Si no quieres backfill automático, pon `catchup=False` y dispara los meses que necesites manualmente desde la UI o con `airflow dags backfill`.

## max_active_runs vs max_active_tasks

Dos límites distintos que suelen confundirse:

- **`max_active_runs`**: cuántas ejecuciones (runs) del DAG pueden estar activas a la vez. Controla el paralelismo entre meses.
- **`max_active_tasks`**: cuántas tasks pueden correr en paralelo dentro de una misma ejecución. Controla el paralelismo entre datasets dentro de un mes.

En el DAG multi-dataset: `max_active_runs=1` (un mes a la vez) y `max_active_tasks=4` (los 4 datasets de ese mes en paralelo).
