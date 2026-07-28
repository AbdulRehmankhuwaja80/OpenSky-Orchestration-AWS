"""Consumes OpenSky Network aircraft state vectors from Kafka and writes them as JSON-lines
batches to the Amazon S3 data lake bronze layer (bronze/opensky/) - the ingestion-layer
counterpart to dlt's OpenAQ batch pipeline. Spark is kept purely for transformation
(bronze -> silver -> RDS), not ingestion.
"""
import json
import os
import time

import boto3
from dotenv import load_dotenv
from kafka import KafkaConsumer

load_dotenv()

KAFKA_BOOTSTRAP_SERVERS = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
KAFKA_TOPIC = os.environ["KAFKA_TOPIC_OPENSKY"]
BUCKET = os.environ["S3_BUCKET_NAME"]

BATCH_SIZE = 500  # flush after this many messages...
BATCH_INTERVAL_SECONDS = 30  # ...or after this long, whichever comes first

consumer = KafkaConsumer(
    KAFKA_TOPIC,
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    group_id="opensky-to-s3",
    consumer_timeout_ms=5000,  # wake up periodically even with no new messages, so the
    # time-based flush below still fires during quiet periods instead of blocking forever.
)

s3 = boto3.client(
    "s3",
    aws_access_key_id=os.environ["AWS_ACCESS_KEY_ID"],
    aws_secret_access_key=os.environ["AWS_SECRET_ACCESS_KEY"],
    region_name=os.environ["AWS_REGION"],
)


def flush(batch: list) -> None:
    if not batch:
        return
    body = "\n".join(json.dumps(record) for record in batch)
    key = f"bronze/opensky/{int(time.time() * 1000)}.jsonl"
    s3.put_object(Bucket=BUCKET, Key=key, Body=body.encode("utf-8"), ContentType="application/json")
    print(f"Wrote {len(batch)} messages to s3://{BUCKET}/{key}")


def run() -> None:
    batch: list = []
    last_flush = time.time()
    while True:
        for message in consumer:
            batch.append(message.value)
            if len(batch) >= BATCH_SIZE:
                flush(batch)
                batch = []
                last_flush = time.time()
        if batch and (time.time() - last_flush) >= BATCH_INTERVAL_SECONDS:
            flush(batch)
            batch = []
            last_flush = time.time()


if __name__ == "__main__":
    run()
