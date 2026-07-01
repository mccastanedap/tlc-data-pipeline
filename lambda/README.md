# AWS Lambda: `Lambda-Latam-Engineer`

Función que hace la ingesta propiamente dicha: descarga el parquet mensual de un dataset de la NYC TLC y lo sube al data lake en S3. Airflow la invoca; ella hace el trabajo.

- **Región**: `us-east-1`
- **Runtime**: Python 3.x
- **Trigger**: invocación directa desde Airflow (`LambdaInvokeFunctionOperator`)

## Contrato de invocación

La Lambda espera un payload JSON con el dataset y el mes a procesar:

```json
{
  "dataset": "yellow_tripdata",
  "date": "2025-01"
}
```

- `dataset`: uno de `yellow_tripdata`, `green_tripdata`, `fhv_tripdata`, `fhvhv_tripdata`.
- `date`: mes a ingestar en formato `YYYY-MM`. Airflow lo inyecta con la plantilla Jinja `{{ data_interval_start.strftime('%Y-%m') }}`.

A partir de esos dos valores la función construye la URL del archivo parquet publicado por la TLC, lo descarga y lo sube a S3 en la partición correspondiente.

## Destino en S3

```
s3://melissa-castaneda-data-lake/landing/{dataset}/year=YYYY/month=MM/<archivo>.parquet
```

El `year` y `month` se derivan del campo `date` del payload, generando el particionado Hive.

## Streaming con upload_fileobj

La subida a S3 usa `upload_fileobj` de boto3 en lugar de descargar el archivo a disco y luego subirlo. `upload_fileobj` consume un objeto tipo archivo y lo transfiere a S3 en partes (multipart upload), sin necesidad de materializar el parquet completo en el almacenamiento efímero de la Lambda (que por defecto es de 512 MB en `/tmp`).

Esto importa porque:

- Los parquet de la TLC pueden pesar cientos de MB; evitar el disco reduce el riesgo de quedarse sin espacio.
- El multipart upload permite subir archivos grandes de forma más robusta y reanudable.
- Los permisos `s3:AbortMultipartUpload` y `s3:ListMultipartUploadParts` de la política IAM existen justamente porque la subida es multipart.

## Variables de entorno

Configura estas variables en la función (Configuration > Environment variables):

| Variable       | Ejemplo                        | Descripción                          |
|----------------|--------------------------------|--------------------------------------|
| `BUCKET_NAME`  | `melissa-castaneda-data-lake`  | Bucket de destino en S3              |
| `LANDING_PREFIX` | `landing`                    | Prefijo de la capa raw en el bucket  |

Ajusta los nombres según cómo esté escrito el código de `lambda_function.py`.

## Permisos IAM

El rol de ejecución de la Lambda necesita, como mínimo, permiso para escribir en el bucket. La política de permisos mínimos está en `iam_policy.json`:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "AllowWriteToDataLake",
      "Effect": "Allow",
      "Action": [
        "s3:PutObject",
        "s3:AbortMultipartUpload",
        "s3:ListMultipartUploadParts"
      ],
      "Resource": "arn:aws:s3:::melissa-castaneda-data-lake/*"
    }
  ]
}
```

Además del permiso a S3, adjunta al rol la política gestionada `AWSLambdaBasicExecutionRole` para que la función pueda escribir logs en CloudWatch.

## Despliegue

### Opción A: consola de AWS

1. Crea la función `Lambda-Latam-Engineer` en `us-east-1` con runtime Python.
2. Pega el contenido de `lambda_function.py` en el editor de código.
3. Configura las variables de entorno.
4. En Configuration > Permissions, abre el rol de ejecución y adjunta la política de `iam_policy.json` (como política inline o gestionada) más `AWSLambdaBasicExecutionRole`.
5. Ajusta el timeout y la memoria segun el tamaño de los archivos (por ejemplo, timeout de 5 minutos y 512 MB o más de memoria).

### Opción B: empaquetado por CLI

```bash
zip function.zip lambda_function.py

aws lambda create-function \
  --function-name Lambda-Latam-Engineer \
  --runtime python3.12 \
  --handler lambda_function.lambda_handler \
  --role arn:aws:iam::<ACCOUNT_ID>:role/<LAMBDA_EXECUTION_ROLE> \
  --zip-file fileb://function.zip \
  --region us-east-1 \
  --timeout 300 \
  --memory-size 512
```

Para actualizar el código después de un cambio:

```bash
zip function.zip lambda_function.py
aws lambda update-function-code \
  --function-name Lambda-Latam-Engineer \
  --zip-file fileb://function.zip \
  --region us-east-1
```

## Prueba manual

Puedes invocar la función desde la CLI para verificar un mes puntual sin pasar por Airflow:

```bash
aws lambda invoke \
  --function-name Lambda-Latam-Engineer \
  --payload '{"dataset": "yellow_tripdata", "date": "2025-01"}' \
  --cli-binary-format raw-in-base64-out \
  --region us-east-1 \
  response.json

cat response.json
```

Luego confirma que el objeto llegó a S3:

```bash
aws s3 ls s3://melissa-castaneda-data-lake/landing/yellow_tripdata/year=2025/month=01/
```

## Nota

El archivo `lambda_function.py` con el código de la función se agrega por separado.
