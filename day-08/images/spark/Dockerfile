# Image for the Day 5 Spark tasks (Bronze, Silver, Gold). The CODE is not inside the image:
# docker compose / Airflow mounts day-05 from your computer, so a code change needs no rebuild.
# Build from the repository root:  docker build -f day-08/images/spark/Dockerfile -t retailco-spark:latest .
FROM python:3.12-slim-bookworm

# Spark needs Java
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*

COPY day-05/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

# Start Spark once while building, so the Delta jar files are downloaded now and not at every run.
RUN python -c "from pyspark.sql import SparkSession; from delta import configure_spark_with_delta_pip as c; \
b = (SparkSession.builder.master('local[1]') \
     .config('spark.sql.extensions', 'io.delta.sql.DeltaSparkSessionExtension') \
     .config('spark.sql.catalog.spark_catalog', 'org.apache.spark.sql.delta.catalog.DeltaCatalog')); \
c(b).getOrCreate().stop()"

WORKDIR /app/day-05
