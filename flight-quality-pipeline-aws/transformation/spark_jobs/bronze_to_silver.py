"""Cleans bronze OpenAQ/OpenSky data and writes deduplicated, typed output to the silver layer.

Spark reads/writes plain local parquet/json under /tmp/spark_local/ - s3_utils.py handles moving
files to/from Amazon S3 before and after, so Spark itself never needs a Hadoop s3a connector jar
(see the module docstring there for why).
"""
import os
import shutil

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

import s3_utils as blob

# Scope which source(s) to (re)process - avoids duplicating an already-processed source's
# output when only the other one has new bronze data. Default: both.
SOURCES = os.environ.get("TRANSFORM_SOURCES", "openaq,opensky").split(",")

LOCAL_ROOT = "/tmp/spark_local"

spark = SparkSession.builder.appName("bronze_to_silver").getOrCreate()


def _clean(df, *, dedup_subset, required_columns, valid_condition=None):
    """Shared cleaning steps: drop duplicate readings, drop rows missing a required field, and
    (optionally) drop rows whose values are outside a physically valid range.
    """
    before = df.count()

    df = df.dropDuplicates(dedup_subset) if dedup_subset else df.dropDuplicates()
    after_dedup = df.count()

    df = df.dropna(subset=required_columns)
    after_dropna = df.count()

    if valid_condition is not None:
        df = df.filter(valid_condition)
    after_valid = df.count()

    print(
        f"  {before} bronze rows -> {after_dedup} after dedup -> {after_dropna} after dropping "
        f"nulls -> {after_valid} after range checks"
    )
    return df


def _process(name: str, bronze_prefix: str, silver_prefix: str, read_format: str, **clean_kwargs):
    local_bronze = f"{LOCAL_ROOT}/bronze_{name}"
    local_silver = f"{LOCAL_ROOT}/silver_{name}"
    shutil.rmtree(local_bronze, ignore_errors=True)
    shutil.rmtree(local_silver, ignore_errors=True)

    downloaded = blob.download_prefix(
        bronze_prefix, local_bronze, extension=".parquet" if read_format == "parquet" else None
    )
    if downloaded == 0:
        print(f"Skipping {name}: no files found under {bronze_prefix}")
        return

    df = spark.read.parquet(local_bronze) if read_format == "parquet" else spark.read.json(local_bronze)
    silver_df = _clean(df, **clean_kwargs)

    # overwrite, not append: bronze is cumulative (grows every ingestion run) and this job
    # always reprocesses the *entire* bronze prefix, so silver must always be replaced with
    # the current full deduped snapshot - appending would re-stack the same rows on every run.
    silver_df.write.mode("overwrite").parquet(local_silver)
    blob.clear_prefix(silver_prefix)
    uploaded = blob.upload_dir(local_silver, silver_prefix)
    print(f"Wrote {silver_df.count()} rows ({uploaded} files) to {silver_prefix}")


# OpenSky state vectors (written to bronze/opensky by the opensky-to-blob Kafka consumer,
# ingestion/opensky_stream/kafka_to_blob.py - Spark only transforms here, it doesn't ingest)
if "opensky" in SOURCES:
    _process(
        "opensky",
        "bronze/opensky/",
        "silver/opensky/",
        read_format="json",
        dedup_subset=["icao24", "observed_at"],
        required_columns=["icao24", "latitude", "longitude", "observed_at"],
        valid_condition=(F.col("latitude").between(-90, 90))
        & (F.col("longitude").between(-180, 180)),
    )

# OpenAQ measurements: dlt writes the actual table under bronze/openaq/openaq_measurements/,
# alongside its own _dlt_loads/_dlt_pipeline_state/_dlt_version bookkeeping folders at the
# bronze/openaq/ level, which aren't parquet - so read the table subfolder directly.
if "openaq" in SOURCES:
    _process(
        "openaq",
        "bronze/openaq/openaq_measurements/",
        "silver/openaq/",
        read_format="parquet",
        # A full-row dropDuplicates() can't catch the same sensor reading pulled again by a
        # later dlt run - dlt stamps every row with a unique _dlt_load_id/_dlt_id per
        # ingestion, so two copies of the identical measurement never compare as equal rows.
        # (sensor_id, timestamp) is the real business key: one reading per sensor per window.
        dedup_subset=["sensor_id", "period__datetime_from__utc"],
        required_columns=["value", "parameter", "location_id", "period__datetime_from__utc"],
        valid_condition=F.col("value") >= 0,
    )

spark.stop()
