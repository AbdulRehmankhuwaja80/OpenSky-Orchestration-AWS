# Data Lake Layout — Amazon S3 bucket `rtdp-data-lake2`

| Prefix | Populated by | Contents |
|---|---|---|
| `bronze/openaq/` | dlt (`ingestion/openaq_batch`) | Historical OpenAQ air quality measurements, as returned by the API |
| `bronze/opensky/` | Kafka consumer (`ingestion/opensky_stream/kafka_to_s3.py`) | Untouched OpenSky Network aircraft state vectors, read off the Kafka topic |
| `silver/openaq/` | Spark batch (`bronze_to_silver.py`) | Deduplicated OpenAQ measurements |
| `silver/opensky/` | Spark batch (`bronze_to_silver.py`) | Deduplicated OpenSky state vectors |

Ingestion tools (dlt, the Kafka consumer) land bronze data directly in the bucket; Spark is used
purely for transformation (`bronze/` -> `silver/` -> RDS), never for ingestion. Spark itself
never talks to S3 via Hadoop's s3a connector - it downloads/uploads via the plain `boto3` SDK
(see [transformation/spark_jobs/s3_utils.py](../transformation/spark_jobs/s3_utils.py)), avoiding
a Hadoop-AWS connector jar entirely.

`silver/openaq/` and `silver/opensky/` are then loaded into Amazon RDS for SQL Server (schema
`dbo`) by `silver_to_sql.py` as tables `openaq_processed` and `opensky_processed`.

This bucket and prefix convention is referenced by the Spark jobs in
[transformation/spark_jobs](../transformation/spark_jobs), the dlt pipeline in
[ingestion/openaq_batch](../ingestion/openaq_batch), and the Kafka consumer in
[ingestion/opensky_stream](../ingestion/opensky_stream).
