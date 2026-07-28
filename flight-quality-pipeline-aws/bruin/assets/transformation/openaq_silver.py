""" @bruin
name: bruin_openaq_silver
image: python:3.11
depends:
  - bruin_openaq_bronze
description: |
  Cleans the bronze OpenAQ readings (dedupe on sensor+timestamp, drop nulls, drop invalid
  values) and writes a single deduped parquet snapshot to the Amazon S3 silver layer. Plain
  script asset, same reasoning as openaq_bronze.py - Bruin's materialize() targets a warehouse
  connection, not a bucket path, so the bronze->silver step stays outside that mechanism.
@bruin """

import io
import json
import os
import time
from pathlib import Path

import boto3
import pandas as pd
from dotenv import load_dotenv

REPO_ROOT = Path(__file__).resolve().parents[3]
load_dotenv(REPO_ROOT / ".env")

BUCKET = os.environ["S3_BUCKET_NAME"]
REQUIRED_COLUMNS = ["sensor_id", "value", "parameter", "datetime_from_utc"]


def _client():
    return boto3.client(
        "s3",
        aws_access_key_id=os.environ["AWS_ACCESS_KEY_ID"],
        aws_secret_access_key=os.environ["AWS_SECRET_ACCESS_KEY"],
        region_name=os.environ["AWS_REGION"],
    )


def read_bronze() -> pd.DataFrame:
    s3 = _client()
    rows = []
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=BUCKET, Prefix="bronze/bruin_openaq/"):
        for obj in page.get("Contents", []):
            text = s3.get_object(Bucket=BUCKET, Key=obj["Key"])["Body"].read().decode("utf-8")
            rows.extend(json.loads(line) for line in text.splitlines() if line.strip())
    return pd.DataFrame(rows)


def clean(df: pd.DataFrame) -> pd.DataFrame:
    before = len(df)
    if df.empty:
        print("No bronze rows to clean.")
        return df
    df = df.drop_duplicates(subset=["sensor_id", "datetime_from_utc"])
    df = df.dropna(subset=REQUIRED_COLUMNS)
    df = df[df["value"] >= 0]
    print(f"  {before} bronze rows -> {len(df)} after dedup/null/range cleaning")
    return df


def write_silver(df: pd.DataFrame) -> None:
    s3 = _client()

    # Clear the target prefix before writing - relying on a library's own "overwrite" semantics
    # was already found (in the main pipeline, this project) to sometimes leave stale files
    # sitting alongside the new one, silently double-counted on the next read.
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=BUCKET, Prefix="silver/bruin_openaq/"):
        keys = [{"Key": obj["Key"]} for obj in page.get("Contents", [])]
        if keys:
            s3.delete_objects(Bucket=BUCKET, Delete={"Objects": keys})

    if df.empty:
        print("No rows survived cleaning - nothing written to silver.")
        return

    buffer = io.BytesIO()
    df.to_parquet(buffer, index=False)
    key = f"silver/bruin_openaq/{int(time.time() * 1000)}.parquet"
    s3.put_object(Bucket=BUCKET, Key=key, Body=buffer.getvalue())
    print(f"Wrote {len(df)} rows to s3://{BUCKET}/{key}")


write_silver(clean(read_bronze()))
