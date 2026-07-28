# flight_quality_pipeline (AWS)

AWS-native sibling of the GCP `flight-quality-pipeline` (and Azure `flight-quality-pipeline-azure`)
projects - same architecture and same three independent pipelines (Kafka/OpenSky streaming,
dlt/OpenAQ batch, Bruin-managed pipeline), rebuilt on Amazon S3 + Amazon RDS for SQL Server
instead of GCS + BigQuery. Meant to run side-by-side with the other stack(s) on the same machine
for a joint submission - see the port/network table below for how they avoid colliding.

End-to-end pipeline joining historical OpenAQ air-quality data with live OpenSky Network
flight-tracking data, so the dashboard can relate air traffic activity to pollution (flight
counts, altitude and speed as a proxy for regional air-traffic intensity, alongside pollutant
concentration). Data volumes are deliberately kept small throughout (limited backfill window,
capped row counts, a couple of fixed bounding-box regions) since this is a learning/presentation
project, not a production-scale pipeline.

```
OpenAQ Historical API ──────────> dlt ──────────────────────┐
                                                              ├─> S3 bronze/{openaq,opensky}
OpenSky Network API (poll) -> Kafka Producer -> Kafka -> Kafka consumer ┘        │
                                                                              ▼
                                                       Spark (bronze_to_silver)
                                                                              │
                                                                              ▼
                                                       S3 silver/{openaq,opensky}
                                                                              │
                                                                              ▼
                                                       Spark (silver_to_sql)
                                                                              │
                                                                              ▼
                                            Amazon RDS for SQL Server (schema dbo)
                                                                              │
                                                                              ▼
                          dbt: stg_openaq, stg_opensky -> marts/batch, marts/streaming, marts/correlation
                                                                              │
                                                                              ▼
                                                       Streamlit dashboard (historical, live, combined KPIs)

                              Kestra orchestrates the OpenAQ batch chain above (ingest -> Spark -> dbt).
                              The OpenSky producer + consumer run continuously, independent of Kestra.
```

Spark never talks to S3 or RDS through Hadoop/Spark-native connectors - see
[transformation/spark_jobs/s3_utils.py](transformation/spark_jobs/s3_utils.py)'s docstring for
why (in short: it avoids the fragile Maven/classpath issues the GCP project's `gcs-connector` and
`spark-3.5-bigquery` packages caused). S3 I/O goes through the plain `boto3` SDK; the warehouse
load goes through a single stable `mssql-jdbc` jar, downloaded once at image build time - no
`--packages` dependency resolution at runtime at all.

AWS resources this project targets (all sourced from `.env`):
- S3 bucket: `S3_BUCKET_NAME`
- Amazon RDS for SQL Server instance: `RDS_SQL_SERVER` / `RDS_SQL_DATABASE`

Bucket layout (see [data_lake/README.md](data_lake/README.md) for details):
```
bronze/openaq/          bronze/opensky/
silver/openaq/          silver/opensky/
```

## Running alongside the GCP and Azure projects

Every published port, container name, and Docker network here is namespaced separately from both
other stacks so all three can run on the same machine at once:

| Service | GCP stack | Azure stack | AWS stack (this project) |
|---|---|---|---|
| Kestra UI | `localhost:8080` | `localhost:9080` | `localhost:11080` |
| Kafka UI | `localhost:8081` | `localhost:9081` | `localhost:10081` |
| Kafka broker | `localhost:9092`/`9093` | `localhost:19092`/`19093` | `localhost:29092`/`29093` |
| Streamlit dashboard | `localhost:8501` | `localhost:9501` | `localhost:10501` |
| Docker network | `pipeline_net` | `pipeline_net_azure` | `pipeline_net_aws` |
| Container names | `kestra`, `kafka`, `spark-batch`, ... | `az-kestra`, `az-kafka`, ... | `aws-kestra`, `aws-kafka`, ... |

Create this stack's network once, separately from the others:
```
docker network create pipeline_net_aws
```

## Folder structure

```
.
├── .env                          # real credentials (git-ignored)
├── .env.example                  # template, safe to commit
├── data_lake/                    # S3 bucket layer/prefix conventions (docs)
├── warehouse/rds_sql/ddl/         # RDS table notes + manual DDL + validation checks
│
├── ingestion/
│   ├── openaq_batch/              # dlt pipeline -> S3 bronze layer (batch)
│   └── opensky_stream/            # producer.py (API poll -> Kafka), kafka_to_s3.py (Kafka -> bronze/opensky)
│
├── transformation/spark_jobs/
│   ├── s3_utils.py                 # shared S3 <-> local-disk helpers (download/upload/clear)
│   ├── bronze_to_silver.py        # cleans + dedupes both sources
│   └── silver_to_sql.py           # loads silver into RDS via JDBC
│
├── dbt/air_quality_dbt/
│   ├── profiles.yml                # dbt-sqlserver target config (reads RDS_SQL_* env vars)
│   └── models/
│       ├── staging/                # stg_openaq, stg_opensky
│       └── marts/
│           ├── batch/               # OpenAQ-only marts (daily summary, most polluted days)
│           ├── streaming/           # OpenSky-only marts (latest state vector per aircraft)
│           └── correlation/         # cross-domain marts (flight activity vs air quality, by country+day)
│
├── dashboard/app.py                # Streamlit dashboard - reads RDS via pyodbc
│
├── bruin/                          # standalone second OpenAQ pipeline (see bruin/README.md)
│
├── docker/
│   ├── kafka/                      # aws-kafka, aws-kafka-ui
│   ├── opensky-producer/           # OpenSky Network API -> Kafka
│   ├── opensky-consumer/           # Kafka -> bronze/opensky (S3)
│   ├── dlt/                        # aws-dlt-openaq
│   ├── spark/                      # aws-spark-batch
│   ├── dbt/                        # aws-dbt (includes msodbcsql18 ODBC driver)
│   ├── dashboard/                  # aws-dashboard (includes msodbcsql18 ODBC driver)
│   └── kestra/                     # aws-kestra, aws-kestra-postgres
│
└── orchestration/kestra/flows/      # air_quality_pipeline_flow.yml (AWS version)
```

## Setup

1. Create an IAM user with programmatic access and an S3 + RDS policy, and note the access
   key/secret. Create the S3 bucket:
   ```
   aws s3 mb s3://rtdp-data-lake2 --region us-east-1
   ```
2. Create the RDS for SQL Server instance (Express edition is free-tier eligible - 750 hrs/month
   for 12 months on `db.t3.micro`):
   ```
   aws rds create-db-instance ^
     --db-instance-identifier flight-quality-sql ^
     --db-instance-class db.t3.micro ^
     --engine sqlserver-ex ^
     --master-username sqladmin ^
     --master-user-password "YourStrongP@ssw0rd123" ^
     --allocated-storage 20 ^
     --publicly-accessible
   ```
   Wait for it to become available (`aws rds describe-db-instances --db-instance-identifier flight-quality-sql`
   until `DBInstanceStatus` is `available`), then note its `Endpoint.Address`.
3. Open the security group RDS created for you and add an inbound rule allowing TCP 1433 from
   your own IP (Console: EC2 -> Security Groups -> the one attached to the RDS instance ->
   Inbound rules -> Add rule -> Type: MSSQL, Source: My IP).
4. Once connected (via SSMS, Azure Data Studio, or `sqlcmd`), create the target database:
   ```sql
   CREATE DATABASE air_quality_dw;
   ```
5. Fill in `.env` with the real access key/secret, S3 bucket name, RDS endpoint/database/user/
   password, plus your OpenSky and OpenAQ credentials.
6. Create the Docker network: `docker network create pipeline_net_aws`

## Running

```
# Streaming leg (continuous):
docker compose -f docker/kafka/docker-compose.yml up -d
docker compose -f docker/opensky-producer/docker-compose.yml up -d --build
docker compose -f docker/opensky-consumer/docker-compose.yml up -d --build

# Batch leg (one-off / scheduled by Kestra):
docker compose -f docker/dlt/docker-compose.yml up --build
docker compose -f docker/spark/docker-compose.yml run --rm aws-spark-batch spark-submit --master local[*] --jars /app/jars/mssql-jdbc-12.8.1.jre11.jar /app/transformation/spark_jobs/bronze_to_silver.py
docker compose -f docker/spark/docker-compose.yml run --rm aws-spark-batch spark-submit --master local[*] --jars /app/jars/mssql-jdbc-12.8.1.jre11.jar /app/transformation/spark_jobs/silver_to_sql.py
docker compose -f docker/dbt/docker-compose.yml up --build

# Orchestration:
docker compose -f docker/kestra/docker-compose.yml up -d --build
# then import orchestration/kestra/flows/air_quality_pipeline_flow.yml via Flows -> Create in the
# Kestra UI at http://localhost:11080 - update PROJECT_DIR in docker/kestra/docker-compose.yml
# first to wherever this project actually lives on your machine.

# Dashboard:
docker compose -f docker/dashboard/docker-compose.yml up -d --build
# -> http://localhost:10501
```

Kestra's flow already runs the batch chain (ingestion -> Spark -> dbt) on its own schedule, so
once it's running you don't need to invoke those commands manually. The OpenSky producer/consumer
are always-on services started independently via `docker compose up -d` (above) — Kestra doesn't
manage them, since they're continuous, not scheduled batch jobs.

## dbt models

| Model | Path | Notes |
|---|---|---|
| `stg_openaq` | `models/staging/stg_openaq.sql` | from `openaq_processed` |
| `stg_opensky` | `models/staging/stg_opensky.sql` | from `opensky_processed` |
| `mart_openaq_daily_summary` | `models/marts/batch/` | daily avg/min/max per location+parameter |
| `mart_openaq_most_polluted_days` | `models/marts/batch/` | top 20 PM2.5 days |
| `mart_opensky_latest` | `models/marts/streaming/` | latest state vector per aircraft |
| `mart_flight_air_quality_correlation` | `models/marts/correlation/` | daily OpenAQ + OpenSky aggregates joined on country+day |

Same T-SQL dialect as the Azure project's Azure SQL Database (RDS for SQL Server is the same
engine family): `date(x)` -> `cast(x as date)`, no referencing a `SELECT`-list alias in
`GROUP BY`, and `LIMIT n` -> `TOP n`.

## Dashboard

`dashboard/app.py` (Streamlit) reads the marts above directly from RDS via `pyodbc` and renders
three tabs: **Historical (OpenAQ)** — avg PM2.5/PM10/NO2/O3, pollution trend, most polluted days;
**Live (OpenSky)** — current altitude/ground speed/heading/vertical rate per tracked aircraft;
**Combined** — flight count vs PM2.5, avg altitude vs PM2.5, avg ground speed vs PM10, flight
count vs NO2.

## Notes / next steps

- No service-account keyfile is needed anywhere in this project - S3 uses an access key/secret
  pair and RDS uses a plain username/password, both just strings in `.env`.
- `db.t3.micro` / `sqlserver-ex` keeps this within the RDS free tier for the first 12 months -
  check the Billing console if you're unsure whether you're still inside it.
- `OPENAQ_MAX_ROWS_PER_SENSOR`, `OPENAQ_MAX_LOCATIONS_PER_COUNTRY`, `OPENAQ_BACKFILL_DAYS`, and the
  small `OPENSKY_BBOXES` list in `.env` keep data volume small on purpose while still spanning
  every pollutant/location/country the dashboard needs — raise them once you outgrow the
  learning/demo scope.
- If `silver_to_sql.py` or dbt runs hang or refuse connections, the RDS security group inbound
  rule (step 3 in Setup) is the most common culprit - your IP may have changed since you added it.
