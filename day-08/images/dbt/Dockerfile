# Image for the Day 7 dbt tasks (DuckDB). The project is mounted from your computer, not copied.
# Build from the repository root:  docker build -f day-08/images/dbt/Dockerfile -t retailco-dbt:latest .
FROM python:3.12-slim-bookworm

COPY day-07/retailco_dbt/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

WORKDIR /app/day-07/retailco_dbt
