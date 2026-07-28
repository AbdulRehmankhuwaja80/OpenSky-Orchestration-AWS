""" @bruin
name: dbo.bruin_openaq_processed
image: python:3.11
connection: mssql-default
depends:
  - bruin_openaq_silver

materialization:
  type: table
  strategy: create+replace

columns:
  - name: sensor_id
    type: integer
    checks:
      - name: not_null
  - name: parameter
    type: string
    checks:
      - name: not_null
  - name: value
    type: float
    checks:
      - name: not_null
      - name: non_negative
  - name: country
    type: string
    checks:
      - name: not_null

description: |
  Loads the cleaned Amazon S3 silver/bruin_openaq/ parquet into Amazon RDS for SQL Server as
  dbo.bruin_openaq_processed. This is the only asset in the Bruin pipeline that touches the
  warehouse - everything upstream (bronze, silver) is plain S3 file handling. Bruin's own mssql
  connector handles the actual load (see .bruin.yml's mssql-default connection block, pointed at
  the RDS endpoint), not this Python asset - it only needs to return a DataFrame.
  Uses create+replace, not append/merge: each run fully replaces the table with the current
  deduped snapshot, since the main pipeline's Spark jobs hit a real duplicate-accumulation bug
  this session from repeatedly appending on every run instead.
@bruin """

import io
import os
from pathlib import Path

import boto3
import pandas as pd
import pyarrow.parquet as pq
from dotenv import load_dotenv

REPO_ROOT = Path(__file__).resolve().parents[3]
load_dotenv(REPO_ROOT / ".env")

BUCKET = os.environ["S3_BUCKET_NAME"]


def materialize():
    s3 = boto3.client(
        "s3",
        aws_access_key_id=os.environ["AWS_ACCESS_KEY_ID"],
        aws_secret_access_key=os.environ["AWS_SECRET_ACCESS_KEY"],
        region_name=os.environ["AWS_REGION"],
    )
    frames = []
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=BUCKET, Prefix="silver/bruin_openaq/"):
        for obj in page.get("Contents", []):
            if not obj["Key"].endswith(".parquet"):
                continue
            data = s3.get_object(Bucket=BUCKET, Key=obj["Key"])["Body"].read()
            frames.append(pq.read_table(io.BytesIO(data)).to_pandas())
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()
