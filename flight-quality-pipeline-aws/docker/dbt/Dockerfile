# syntax=docker/dockerfile:1

FROM python:3.11-slim

# Install Microsoft ODBC Driver 18 for SQL Server
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
        curl \
        gnupg2 \
        apt-transport-https \
        ca-certificates \
        unixodbc-dev && \
    curl -fsSL https://packages.microsoft.com/keys/microsoft.asc | gpg --dearmor -o /usr/share/keyrings/microsoft-prod.gpg && \
    echo "deb [signed-by=/usr/share/keyrings/microsoft-prod.gpg] https://packages.microsoft.com/debian/12/prod bookworm main" > /etc/apt/sources.list.d/mssql-release.list && \
    apt-get update && \
    ACCEPT_EULA=Y apt-get install -y msodbcsql18 && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /usr/app/dbt

# Upgrade pip
RUN python -m pip install --upgrade pip setuptools wheel

# Install dbt SQL Server adapter
RUN pip install --no-cache-dir \
    "dbt-core==1.10.13" \
    "dbt-sqlserver==1.9.2"

COPY dbt/air_quality_dbt ./air_quality_dbt

WORKDIR /usr/app/dbt/air_quality_dbt

ENV DBT_PROFILES_DIR=/usr/app/dbt/air_quality_dbt

ENTRYPOINT ["dbt"]
CMD ["run"]