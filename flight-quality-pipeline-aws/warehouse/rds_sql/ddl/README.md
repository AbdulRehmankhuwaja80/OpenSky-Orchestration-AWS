# Amazon RDS for SQL Server Warehouse — schema `dbo`

Tables in this schema are created by the Spark job
([transformation/spark_jobs/silver_to_sql.py](../../../transformation/spark_jobs/silver_to_sql.py)),
which reads from the S3 bucket's `silver/` layer:

- `openaq_processed` — cleaned/deduplicated OpenAQ historical air quality data
- `opensky_processed` — cleaned/deduplicated OpenSky Network aircraft state vectors

These two tables are declared as dbt sources in
[dbt/air_quality_dbt/models/staging/sources.yml](../../../dbt/air_quality_dbt/models/staging/sources.yml)
and consumed by the staging/marts models.

Add any manual DDL (indexes, constraints, views, etc.) as `.sql` files in this folder.
