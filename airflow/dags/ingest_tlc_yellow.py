"""
DAG: Ingesta mensual de Yellow Taxi Trip Data desde la NYC TLC a S3.

Invoca una Lambda en AWS que descarga el archivo parquet del mes correspondiente
y lo guarda en s3://melissa-castaneda-data-lake/landing/yellow_tripdata/...

Schedule: mensual, ejecuta al inicio de cada mes para procesar el mes anterior.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.amazon.aws.operators.lambda_function import LambdaInvokeFunctionOperator


# ========== Configuración por defecto de las tasks ==========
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
    dag_id="ingest_tlc_yellow_tripdata",
    description="Ingesta mensual de Yellow Taxi Trip Data desde TLC a S3",
    schedule="@monthly",
    start_date=datetime(2025, 5, 1),
    catchup=True,
    max_active_runs=1,
    default_args=default_args,
    tags=["tlc", "ingestion", "lambda", "s3"],
) as dag:

    # ========== Task 1: invocar la Lambda de ingesta ==========
    invoke_ingestion = LambdaInvokeFunctionOperator(
        task_id="invoke_ingestion_lambda",
        function_name="Lambda-Latam-Engineer",
        payload='{"dataset": "yellow_tripdata", "date": "{{ data_interval_start.strftime(\'%Y-%m\') }}"}',
        aws_conn_id="aws_default",
        log_type="Tail",
    )

    invoke_ingestion