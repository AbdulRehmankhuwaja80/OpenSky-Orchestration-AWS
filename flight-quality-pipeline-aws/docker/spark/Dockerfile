# syntax=docker/dockerfile:1
FROM bitnamilegacy/spark:3.5

ENV PYTHONUNBUFFERED=1

USER root
WORKDIR /app

COPY docker/spark/requirements.txt .
RUN --mount=type=cache,target=/root/.cache/pip \
    pip install --default-timeout=180 --retries 10 -r requirements.txt

COPY transformation/spark_jobs ./transformation/spark_jobs

# A single stable JDBC driver jar, downloaded directly - not resolved via spark-submit
# --packages/Ivy at runtime (that route is what caused the GCP project's
# spark-3.5-bigquery Maven-dependency-resolution failures). Spark itself never talks to S3
# directly (see transformation/spark_jobs/s3_utils.py's docstring for why), so no Hadoop-AWS
# connector jar is needed here at all.
RUN mkdir -p /app/jars && \
    curl -fsSL -o /app/jars/mssql-jdbc-12.8.1.jre11.jar \
      https://repo1.maven.org/maven2/com/microsoft/sqlserver/mssql-jdbc/12.8.1.jre11/mssql-jdbc-12.8.1.jre11.jar && \
    chmod a+r /app/jars/mssql-jdbc-12.8.1.jre11.jar

USER 1001
