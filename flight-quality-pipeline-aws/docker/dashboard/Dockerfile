# syntax=docker/dockerfile:1
FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1

# pyodbc needs Microsoft's ODBC Driver 18 for SQL Server installed at the OS level (msodbcsql18) -
# it's not a pure-Python dependency, same reasoning as docker/dbt/Dockerfile.
RUN apt-get update && apt-get install -y --no-install-recommends curl gnupg apt-transport-https && \
    curl -fsSL https://packages.microsoft.com/keys/microsoft.asc | gpg --dearmor -o /usr/share/keyrings/microsoft-prod.gpg && \
    curl -fsSL https://packages.microsoft.com/config/debian/12/prod.list | tee /etc/apt/sources.list.d/mssql-release.list && \
    apt-get update && \
    ACCEPT_EULA=Y apt-get install -y --no-install-recommends msodbcsql18 unixodbc-dev && \
    apt-get purge -y --auto-remove curl gnupg apt-transport-https && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY docker/dashboard/requirements.txt .
RUN --mount=type=cache,target=/root/.cache/pip \
    pip install --default-timeout=180 --retries 10 -r requirements.txt

COPY dashboard ./dashboard

EXPOSE 8501

CMD ["streamlit", "run", "dashboard/app.py", "--server.address=0.0.0.0"]
