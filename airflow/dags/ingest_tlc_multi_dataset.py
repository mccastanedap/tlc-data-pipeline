"""
DAG: Ingesta paralela mensual de los 4 datasets de NYC TLC.

Datasets:
  - yellow_tripdata  : Taxis amarillos (Manhattan)
  - green_tripdata   : Taxis verdes (afueras)
  - fhv_tripdata     : For-Hire Vehicles clásicos
  - fhvhv_tripdata   : High Volume FHV (Uber, Lyft)

Cada mes, invoca 4 Lambdas EN PARALELO, una por cada dataset.
Cada Lambda descarga su parquet y lo sube a S3 con particionado Hive:
    s3://melissa-castaneda-data-lake/landing/{dataset}/year=YYYY/month=MM/

Schedule: mensual, con backfill controlado para procesar histórico bajo demanda.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.providers.amazon.aws.operators.lambda_function import LambdaInvokeFunctionOperator
from airflow.utils.task_group import TaskGroup


# ========== Configuración ==========
DATASETS = [
    "yellow_tripdata",
    "green_tripdata",
    "fhv_tripdata",
    "fhvhv_tripdata",
]

LAMBDA_FUNCTION_NAME = "Lambda-Latam-Engineer"
AWS_CONN_ID = "aws_default"


# ========== Argumentos por defecto para todas las tasks ==========
default_args = {
    "owner": "melissa",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
    "email_on_retry": False,
}


# ========== Definición del DAG ==========
with DAG(
    dag_id="ingest_tlc_multi_dataset",
    description="Ingesta paralela mensual de los 4 datasets de NYC TLC (yellow, green, fhv, fhvhv)",
    schedule="@monthly",
    start_date=datetime(2025, 4, 1),
    catchup=True,
    max_active_runs=1,
    max_active_tasks=4,
    default_args=default_args,
    tags=["tlc", "ingestion", "multi-dataset", "parallel"],
) as dag:

    # --- Tasks marcadoras de inicio y fin ---
    start = EmptyOperator(task_id="start")
    end = EmptyOperator(task_id="end")

    # --- Grupo de tasks paralelas, una por dataset ---
    with TaskGroup(group_id="ingest_datasets") as ingest_group:
        for dataset in DATASETS:
            invoke = LambdaInvokeFunctionOperator(
                task_id=f"invoke_{dataset}",
                function_name=LAMBDA_FUNCTION_NAME,
                payload=(
                    f'{{"dataset": "{dataset}", '
                    f'"date": "{{{{ data_interval_start.strftime(\'%Y-%m\') }}}}"}}'
                ),
                aws_conn_id=AWS_CONN_ID,
                log_type="Tail",
            )

    # --- Dependencias ---
    start >> ingest_group >> end