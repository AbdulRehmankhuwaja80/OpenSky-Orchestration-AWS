"""Loads the silver layer (Amazon S3) into Amazon RDS for SQL Server analytics tables.

Uses a single stable mssql-jdbc driver jar (downloaded directly, not resolved via Spark's
--packages/Ivy) - no dependency tree to resolve at runtime, unlike the GCP project's
spark-3.5-bigquery connector.
"""
import os
import shutil

from pyspark.sql import SparkSession

import s3_utils as blob

SOURCES = os.environ.get("TRANSFORM_SOURCES", "openaq,opensky").split(",")

JDBC_URL = (
    f"jdbc:sqlserver://{os.environ['RDS_SQL_SERVER']}:{os.environ['RDS_SQL_PORT']};"
    f"database={os.environ['RDS_SQL_DATABASE']};encrypt=true;trustServerCertificate=true;"
    "loginTimeout=30"
)
JDBC_PROPERTIES = {
    "user": os.environ["RDS_SQL_USER"],
    "password": os.environ["RDS_SQL_PASSWORD"],
    "driver": "com.microsoft.sqlserver.jdbc.SQLServerDriver",
}

LOCAL_ROOT = "/tmp/spark_local"

spark = SparkSession.builder.appName("silver_to_sql").getOrCreate()


def _load(name: str, silver_prefix: str, table: str) -> None:
    local_silver = f"{LOCAL_ROOT}/silver_{name}"
    shutil.rmtree(local_silver, ignore_errors=True)

    downloaded = blob.download_prefix(silver_prefix, local_silver, extension=".parquet")
    if downloaded == 0:
        print(f"Skipping {name}: no files found under {silver_prefix}")
        return

    df = spark.read.parquet(local_silver)
    (
        df.write.jdbc(
            url=JDBC_URL,
            table=table,
            # overwrite, not append - silver is already the full current deduped snapshot (see
            # bronze_to_silver.py), so the SQL table should always be replaced with it wholesale,
            # not have it stacked on top of whatever was loaded on a previous run.
            mode="overwrite",
            properties=JDBC_PROPERTIES,
        )
    )
    print(f"Wrote {df.count()} rows to {table}")


if "opensky" in SOURCES:
    _load("opensky", "silver/opensky/", "opensky_processed")

if "openaq" in SOURCES:
    _load("openaq", "silver/openaq/", "openaq_processed")

spark.stop()
