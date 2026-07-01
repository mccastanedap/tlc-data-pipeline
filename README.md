# TLC Data Pipeline

Pipeline de ingesta de datos del NYC Taxi & Limousine Commission (TLC) hacia un data lake en Amazon S3, orquestado con Apache Airflow e implementado sobre AWS Lambda.

El pipeline descarga los archivos parquet mensuales que publica la TLC, los sube a un bucket S3 con particionado estilo Hive y deja los datos listos para consumo analítico (consultas con Athena, procesamiento con Spark, cargas a un warehouse, etc.).

## Arquitectura

```
                        NYC TLC (fuente pública)
                     archivos .parquet mensuales
                                 |
                                 | HTTPS (streaming)
                                 v
   +-------------------------------------------------------------+
   |                    AWS Lambda                               |
   |                 Lambda-Latam-Engineer                       |
   |   - Recibe {dataset, date} en el payload                    |
   |   - Descarga el parquet del mes                             |
   |   - Sube a S3 con upload_fileobj (streaming, sin disco)     |
   +-------------------------------------------------------------+
                                 |
                                 | s3:PutObject
                                 v
   +-------------------------------------------------------------+
   |            Amazon S3: melissa-castaneda-data-lake           |
   |                                                             |
   |   landing/{dataset}/year=YYYY/month=MM/<archivo>.parquet    |
   |   (particionado Hive, capa landing / raw)                   |
   +-------------------------------------------------------------+
                                 ^
                                 | invoca (LambdaInvokeFunctionOperator)
                                 |
   +-------------------------------------------------------------+
   |          Apache Airflow (local, Docker Compose)             |
   |                                                             |
   |   DAG 1: ingest_tlc_yellow_tripdata  (un dataset)           |
   |   DAG 2: ingest_tlc_multi_dataset    (4 datasets paralelos) |
   |                                                             |
   |   CeleryExecutor + PostgreSQL + Redis                       |
   +-------------------------------------------------------------+
```

Flujo end to end: Airflow programa la ejecución mensual, invoca la Lambda con un payload que indica el dataset y el mes a procesar; la Lambda descarga el parquet correspondiente desde la TLC y lo sube a S3 en su partición Hive. Airflow solo orquesta e invoca; el trabajo de descarga y carga vive en la Lambda, lo que mantiene el orquestador ligero.

## Datasets ingestados

| Dataset            | Descripción                                       |
|--------------------|---------------------------------------------------|
| `yellow_tripdata`  | Taxis amarillos (principalmente Manhattan)        |
| `green_tripdata`   | Taxis verdes (boroughs exteriores)                |
| `fhv_tripdata`     | For-Hire Vehicles clásicos                        |
| `fhvhv_tripdata`   | High Volume For-Hire Vehicles (Uber, Lyft, etc.)  |

## Estructura del repositorio

```
tlc-data-pipeline/
├── README.md                     Documentación principal (este archivo)
├── .gitignore                    Ignora .env, logs, __pycache__, IDEs, etc.
├── LICENSE                       Licencia MIT
├── airflow/
│   ├── README.md                 Cómo levantar Airflow local
│   ├── docker-compose.yaml       Stack de Airflow (Celery + Postgres + Redis)
│   ├── .env.example              Plantilla de variables de entorno
│   └── dags/
│       ├── ingest_tlc_yellow.py           DAG simple (un dataset)
│       └── ingest_tlc_multi_dataset.py    DAG paralelo (4 datasets)
├── lambda/
│   ├── README.md                 Despliegue de la Lambda, variables, IAM
│   ├── lambda_function.py        Código de la función (se agrega aparte)
│   └── iam_policy.json           Política IAM de permisos mínimos
├── s3/
│   └── README.md                 Estructura del bucket y particionado Hive
└── docs/
    └── architecture.md           Decisiones de diseño y alternativas
```

## Componentes

### AWS Lambda (`Lambda-Latam-Engineer`)

Función en `us-east-1` que hace el trabajo pesado de la ingesta. Recibe un payload JSON con la forma `{"dataset": "yellow_tripdata", "date": "2025-01"}`, construye la URL del archivo parquet publicado por la TLC para ese dataset y mes, lo descarga y lo sube a S3.

La subida usa `upload_fileobj` de boto3, que hace streaming del contenido hacia S3 en partes (multipart) sin materializar el archivo completo en el disco efímero de la Lambda. Esto es clave porque los parquet de la TLC pueden pesar cientos de MB y el almacenamiento local de Lambda es limitado.

Ver `lambda/README.md` para el detalle de despliegue, variables de entorno y permisos.

### Amazon S3 (`melissa-castaneda-data-lake`)

Bucket que actúa como data lake. La capa de aterrizaje (landing) guarda los datos crudos tal cual llegan de la fuente, con particionado Hive:

```
landing/{dataset}/year=YYYY/month=MM/<archivo>.parquet
```

El particionado Hive (`year=YYYY/month=MM`) permite que motores como Athena, Spark o Glue descubran las particiones automáticamente y hagan partition pruning, es decir, leer solo las particiones necesarias para una consulta en lugar de escanear todo el dataset. Ver `s3/README.md`.

### Apache Airflow (orquestación)

Airflow corre localmente con Docker Compose usando CeleryExecutor, PostgreSQL como metadata database y Redis como broker de mensajes. No ejecuta la lógica de ingesta; su rol es programar y coordinar las invocaciones a la Lambda mediante `LambdaInvokeFunctionOperator`.

Hay dos DAGs:

- **`ingest_tlc_yellow_tripdata`**: caso simple, una sola task que ingesta el dataset `yellow_tripdata` cada mes.
- **`ingest_tlc_multi_dataset`**: versión paralela que ingesta los 4 datasets en simultáneo usando un `TaskGroup` y generación dinámica de tasks (una task por dataset dentro de un bucle).

Ambos usan `schedule="@monthly"`, plantillas Jinja para inyectar el mes de ejecución en el payload (`{{ data_interval_start.strftime('%Y-%m') }}`), y la conexión `aws_default` para autenticarse contra AWS. Ver `airflow/README.md` y `docs/architecture.md` para conceptos como catchup, backfill y la diferencia entre `max_active_runs` y `max_active_tasks`.

## Cómo reproducir

### 1. Clonar el repositorio

```bash
git clone https://github.com/mccastanedap/tlc-data-pipeline.git
cd tlc-data-pipeline
```

### 2. Configurar credenciales de AWS

Necesitas un usuario o rol IAM con permisos para invocar la Lambda y escribir en el bucket. Ten a mano el `AWS_ACCESS_KEY_ID` y el `AWS_SECRET_ACCESS_KEY`.

### 3. Desplegar la Lambda

Sigue `lambda/README.md`: crea la función `Lambda-Latam-Engineer` en `us-east-1`, sube el código, configura las variables de entorno y adjunta la política de `lambda/iam_policy.json` al rol de ejecución.

### 4. Crear el bucket S3

Crea el bucket `melissa-castaneda-data-lake` (o el nombre que prefieras, ajustando la Lambda). Ver `s3/README.md` para la estructura esperada.

### 5. Levantar Airflow

```bash
cd airflow
cp .env.example .env
# Edita .env y coloca tus credenciales reales de AWS
docker compose up airflow-init
docker compose up -d
```

La interfaz web queda disponible en `http://localhost:8080` (usuario y contraseña por defecto: `airflow` / `airflow`). Desde ahí puedes activar los DAGs y disparar ejecuciones. Ver `airflow/README.md` para el detalle.

## Autora

**Melissa Castañeda**
GitHub: [@mccastanedap](https://github.com/mccastanedap)

## Licencia

Distribuido bajo licencia MIT. Ver `LICENSE`.
