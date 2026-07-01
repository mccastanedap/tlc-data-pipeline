import os
import json
import time
import logging
from urllib.parse import urlparse
import urllib3
from urllib3.util.retry import Retry
import boto3
from botocore.exceptions import ClientError


# ========== Logging ==========
logger = logging.getLogger()
logger.setLevel(logging.INFO)


# ========== Configuración global ==========
DEFAULT_BUCKET = os.environ.get("S3_BUCKET", "melissa-castaneda-data-lake")
DEFAULT_PREFIX = os.environ.get("S3_PREFIX", "landing")
DEFAULT_TIMEOUT = float(os.environ.get("HTTP_TIMEOUT", "30"))
DEFAULT_RETRIES = int(os.environ.get("HTTP_RETRIES", "5"))

BASE_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data"


# ========== Cliente HTTP con reintentos automáticos ==========
http = urllib3.PoolManager(
    timeout=DEFAULT_TIMEOUT,
    retries=Retry(
        total=DEFAULT_RETRIES,
        backoff_factor=1,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=frozenset(["GET", "HEAD"]),
        raise_on_status=False,
    ),
    headers={"User-Agent": "melissa-tlc-ingestor/1.0"},
)

s3 = boto3.client("s3")


# ========== Helpers ==========
def bad_request(msg, extra=None):
    """Devuelve una respuesta 400 con un mensaje de error claro."""
    logger.error("400 Bad Request: %s", msg)
    body = {"error": msg}
    if extra:
        body.update(extra)
    return {"statusCode": 400, "body": json.dumps(body)}


def server_error(msg, extra=None):
    """Devuelve una respuesta 500 cuando algo falla del lado del servidor."""
    logger.error("500 Server Error: %s", msg)
    body = {"error": msg}
    if extra:
        body.update(extra)
    return {"statusCode": 500, "body": json.dumps(body)}


def build_url(dataset, date):
    """Construye la URL del archivo parquet en CloudFront."""
    return f"{BASE_URL}/{dataset}_{date}.parquet"


def validate_date(date):
    """Verifica que la fecha tenga el formato 'YYYY-MM' y la parte y mes sean válidos."""
    if len(date) != 7 or date[4] != "-":
        raise ValueError("date debe tener formato 'YYYY-MM' (ej: '2025-01')")
    year, month = date.split("-")
    if not (year.isdigit() and month.isdigit()):
        raise ValueError("year y month deben ser numéricos")
    if not (1 <= int(month) <= 12):
        raise ValueError(f"month inválido: {month}")
    return int(year), int(month)


# ========== Handler ==========
def lambda_handler(event, context):
    """
    Descarga un archivo parquet de la TLC y lo guarda en S3.

    Evento esperado:
    {
        "dataset": "yellow_tripdata",
        "date": "2025-01",
        "bucket": "melissa-castaneda-data-lake",   (opcional)
        "prefix": "landing"                         (opcional)
    }
    """
    logger.info("Evento recibido: %s", json.dumps(event))
    start = time.time()

    # --- 1. Validación del evento ---
    try:
        dataset = event["dataset"]
        date = event["date"]
        year, month = validate_date(date)
    except KeyError as e:
        return bad_request(f"Falta campo obligatorio: {e}")
    except ValueError as e:
        return bad_request(str(e))

    bucket = event.get("bucket", DEFAULT_BUCKET)
    prefix = event.get("prefix", DEFAULT_PREFIX).strip("/")

    # --- 2. Construcción de URL y key ---
    url = build_url(dataset, date)
    filename = f"{dataset}_{date}.parquet"
    key = f"{prefix}/{dataset}/year={year}/month={month:02d}/{filename}"

    logger.info("Descargando: %s", url)
    logger.info("Destino: s3://%s/%s", bucket, key)

    # --- 3. Descarga y subida en streaming ---
    response = None
    try:
        response = http.request("GET", url, preload_content=False)

        if response.status != 200:
            return server_error(
                f"Falló la descarga: HTTP {response.status}",
                {"url": url, "status": response.status}
            )

        content_length = response.headers.get("Content-Length")
        logger.info("Tamaño remoto: %s bytes", content_length)

        s3.upload_fileobj(response, bucket, key)

    except ClientError as e:
        logger.exception("Error subiendo a S3")
        return server_error("Error subiendo a S3", {"detail": str(e)})
    except Exception as e:
        logger.exception("Error inesperado")
        return server_error("Error inesperado", {"detail": str(e)})
    finally:
        if response is not None:
            response.release_conn()

    # --- 4. Respuesta exitosa ---
    elapsed = round(time.time() - start, 2)
    logger.info("✅ Subido exitosamente en %ss", elapsed)

    return {
        "statusCode": 200,
        "body": json.dumps({
            "message": "Subido exitosamente",
            "bucket": bucket,
            "key": key,
            "s3_uri": f"s3://{bucket}/{key}",
            "source_url": url,
            "bytes": int(content_length) if content_length and content_length.isdigit() else None,
            "elapsed_sec": elapsed,
        })
    }