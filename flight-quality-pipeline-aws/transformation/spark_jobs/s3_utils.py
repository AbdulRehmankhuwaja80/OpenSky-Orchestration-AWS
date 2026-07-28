"""Shared helpers for moving data between Amazon S3 and local disk around the Spark jobs. Spark
itself never talks to S3 via Hadoop's s3a connector here (that would need matching hadoop-aws +
aws-java-sdk-bundle jar versions to Spark's bundled Hadoop version - the same kind of fragile
classpath problem the GCS connector caused on the GCP side of this project) - instead these
helpers download objects to a local temp directory, Spark reads/writes plain local parquet, and
the result is uploaded back with the plain boto3 SDK.
"""
import os

import boto3

BUCKET = os.environ["S3_BUCKET_NAME"]


def _client():
    return boto3.client(
        "s3",
        aws_access_key_id=os.environ["AWS_ACCESS_KEY_ID"],
        aws_secret_access_key=os.environ["AWS_SECRET_ACCESS_KEY"],
        region_name=os.environ["AWS_REGION"],
    )


def download_prefix(prefix: str, local_dir: str, *, extension: str | None = None) -> int:
    """Downloads every object under `prefix` into `local_dir`, preserving the relative path
    (flattened under local_dir). Returns how many files were downloaded. If `extension` is given,
    only keys ending in it are downloaded (bronze/openaq/ has dlt's own non-parquet bookkeeping
    files sitting alongside the actual data)."""
    s3 = _client()
    os.makedirs(local_dir, exist_ok=True)
    count = 0
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=BUCKET, Prefix=prefix):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            if extension and not key.endswith(extension):
                continue
            relative = key[len(prefix):].lstrip("/")
            if not relative:
                continue
            local_path = os.path.join(local_dir, relative.replace("/", "__"))
            s3.download_file(BUCKET, key, local_path)
            count += 1
    return count


def clear_prefix(prefix: str) -> None:
    s3 = _client()
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=BUCKET, Prefix=prefix):
        keys = [{"Key": obj["Key"]} for obj in page.get("Contents", [])]
        if keys:
            s3.delete_objects(Bucket=BUCKET, Delete={"Objects": keys})


def upload_dir(local_dir: str, prefix: str) -> int:
    """Uploads every file directly under `local_dir` (non-recursive - Spark's local parquet
    output is a flat directory of part-files) to `prefix` in the bucket. Returns how many files
    were uploaded."""
    s3 = _client()
    count = 0
    for name in os.listdir(local_dir):
        local_path = os.path.join(local_dir, name)
        if not os.path.isfile(local_path):
            continue
        key = f"{prefix.rstrip('/')}/{name}"
        s3.upload_file(local_path, BUCKET, key)
        count += 1
    return count
