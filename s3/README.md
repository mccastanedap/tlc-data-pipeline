# Amazon S3: `melissa-castaneda-data-lake`

Bucket que actúa como data lake del pipeline. Aquí aterrizan los datos crudos de la TLC antes de cualquier transformación.

- **Región**: `us-east-1`
- **Capa**: landing (datos raw, tal cual llegan de la fuente)

## Estructura y particionado Hive

Los objetos se organizan bajo el prefijo `landing/` con particionado estilo Hive:

```
melissa-castaneda-data-lake/
└── landing/
    ├── yellow_tripdata/
    │   ├── year=2025/
    │   │   ├── month=01/
    │   │   │   └── yellow_tripdata_2025-01.parquet
    │   │   ├── month=02/
    │   │   │   └── yellow_tripdata_2025-02.parquet
    │   │   └── ...
    │   └── year=2024/
    │       └── ...
    ├── green_tripdata/
    │   └── year=YYYY/month=MM/...
    ├── fhv_tripdata/
    │   └── year=YYYY/month=MM/...
    └── fhvhv_tripdata/
        └── year=YYYY/month=MM/...
```

El patrón general de cada objeto es:

```
landing/{dataset}/year=YYYY/month=MM/<archivo>.parquet
```

## Por qué particionado Hive

El esquema `clave=valor` en el nombre de las carpetas (`year=2025/month=01`) es la convención Hive que entienden de forma nativa Athena, AWS Glue, Spark y Presto/Trino. Sus ventajas:

- **Descubrimiento automático de particiones**: un crawler de Glue o un `MSCK REPAIR TABLE` en Athena detecta `year` y `month` como columnas de partición sin configuración manual.
- **Partition pruning**: una consulta con `WHERE year = 2025 AND month = 1` lee solo los objetos de esa partición en vez de escanear todo el dataset. Menos datos escaneados significa consultas más rápidas y, en Athena, menor costo (se cobra por bytes escaneados).
- **Organización por dataset**: separar por `{dataset}` en el primer nivel mantiene los cuatro conjuntos de datos aislados y facilita aplicar políticas o procesamiento por dataset.

## Cómo recrear el bucket

### Con la CLI de AWS

```bash
# Crear el bucket (us-east-1 es la región por defecto de S3,
# no requiere LocationConstraint)
aws s3api create-bucket \
  --bucket melissa-castaneda-data-lake \
  --region us-east-1

# Bloquear todo acceso público (buena práctica para un data lake)
aws s3api put-public-access-block \
  --bucket melissa-castaneda-data-lake \
  --public-access-block-configuration \
  BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true

# (Opcional) Habilitar versionado
aws s3api put-bucket-versioning \
  --bucket melissa-castaneda-data-lake \
  --versioning-configuration Status=Enabled
```

No hace falta crear las carpetas a mano: la Lambda las genera al escribir el primer objeto de cada partición, ya que en S3 los prefijos se crean implícitamente con la clave del objeto.

## Consumo con Athena (ejemplo)

Una vez que hay datos, se puede definir una tabla externa particionada:

```sql
CREATE EXTERNAL TABLE tlc_landing.yellow_tripdata (
  -- columnas del parquet
)
PARTITIONED BY (year INT, month INT)
STORED AS PARQUET
LOCATION 's3://melissa-castaneda-data-lake/landing/yellow_tripdata/';

-- Cargar las particiones existentes
MSCK REPAIR TABLE tlc_landing.yellow_tripdata;
```

A partir de ahí, `SELECT ... WHERE year = 2025 AND month = 1` aprovecha el partition pruning descrito arriba.
