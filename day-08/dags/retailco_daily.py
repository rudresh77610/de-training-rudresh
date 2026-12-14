"""RetailCo daily DAG (Airflow 3).

Built one task at a time:
  1. wait_for_files   (done)
  2. api_extract      (Day 2, one task per country)
     file_etl         (Day 1 ETL as a container)   <- done
  3. spark_bronze, spark_silver, spark_gold (Day 5)
  4. dbt_build        (Day 7)
  5. quality_summary
  6. notify
"""
import os
from datetime import timedelta

import pendulum
from docker.types import Mount
from airflow.sdk import DAG
from airflow.providers.docker.operators.docker import DockerOperator
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.sensors.filesystem import FileSensor

# SECRETS: no password, token or webhook is written in this file. They come from
# environment variables or Airflow Connections/Variables (see day08/.env.example).
COUNTRIES = ["IN", "AE", "SA"]

# Files for each day are dropped here. In Docker this folder is /opt/airflow/inbox.
# It is the Day 1 data folder (retailco_etl/data), so the sensor and the Day 1 container see the same files.
INBOX = "/opt/airflow/inbox"

# Rules that every task gets (a task can change them for itself).
default_args = {
    "owner": "rudresh",
    "retries": 2,                               # try again 2 times before the task is marked failed
    "retry_delay": timedelta(minutes=10),       # wait 10 minutes between tries
    "execution_timeout": timedelta(hours=2),    # a task running longer than 2 hours is stopped
}

with DAG(
    dag_id="retailco_daily",
    description="RetailCo: files -> API -> Spark -> dbt -> quality -> notify",
    schedule="0 6 * * *",                                      # every day at 06:00
    start_date=pendulum.datetime(2026, 12, 14, tz="Asia/Kolkata"),   # the first day it should run
    catchup=True,                  # if Airflow was down, it runs the days it missed (one by one)
    max_active_runs=1,             # one run at a time, so old days do not run on top of each other
    default_args=default_args,
    tags=["retailco"],
) as dag:

    # Task 1: wait until the day's file exists. {{ ds_nodash }} is the run date, like 20261214.
    wait_for_files = FileSensor(
        task_id="wait_for_files",
        filepath=INBOX + "/sales_orders_{{ ds_nodash }}.csv",
        poke_interval=300,        # look again every 5 minutes
        timeout=4 * 60 * 60,      # give up after 4 hours: the run FAILS, it never uses old files
        mode="reschedule",        # free the worker slot between looks
        retries=0,                # no retry: after 4 hours of waiting, a retry would only wait 4 more
        execution_timeout=timedelta(hours=5),
    )

    # Task 2: load the API records of the run day (Day 2), ONE task per country.
    # .expand() is dynamic task mapping: Airflow makes 3 copies of this task while the DAG runs,
    # one for each country. They run side by side, and one failing country can be retried alone.
    api_extract = BashOperator.partial(
        task_id="api_extract",
    ).expand(
        bash_command=["python3 /opt/airflow/tasks/api_extract.py {{ ds }} " + country for country in COUNTRIES],
    )

    # Task 2b: the Day 1 file ETL, run as a CONTAINER (image retailco-etl:latest, built from retailco_etl/Dockerfile).
    # Airflow starts the container, waits for it, and the container is removed when it ends.
    # Mount sources must be paths on YOUR computer, because Docker runs there. HOST_ETL_DIR is set in .env.
    HOST_ETL_DIR = os.environ.get("HOST_ETL_DIR", "/path/to/retailco_etl")
    file_etl = DockerOperator(
        task_id="file_etl",
        image="retailco-etl:latest",
        command="--date {{ ds }}",                 # the image runs: python -m pipeline --date <day>
        docker_url="unix://var/run/docker.sock",
        # Every folder that must SURVIVE the container is mounted. A folder that is not mounted
        # is thrown away when the container ends, and the next day would start from nothing.
        #   output          clean sales, one folder per country and date (replaced for the same date)
        #   analytics/output  the star schema (dim_store, dim_item, dim_order, fact_sales), it grows day by day
        #   the three reject folders   rejected rows, kept for the audit
        mounts=[
            Mount(source=HOST_ETL_DIR + "/data", target="/app/data", type="bind", read_only=True),
            Mount(source=HOST_ETL_DIR + "/output", target="/app/output", type="bind"),
            Mount(source=HOST_ETL_DIR + "/analytics/output", target="/app/analytics/output", type="bind"),
            Mount(source=HOST_ETL_DIR + "/validate/rejected", target="/app/validate/rejected", type="bind"),
            Mount(source=HOST_ETL_DIR + "/transform/rejected", target="/app/transform/rejected", type="bind"),
            Mount(source=HOST_ETL_DIR + "/ingest/bad_rows", target="/app/ingest/bad_rows", type="bind"),
        ],
        mount_tmp_dir=False,
        auto_remove="success",
    )

    # ORDER OF THE TASKS. Each arrow means "start only after the left task SUCCEEDED".
    # If one task fails, every task on its right is skipped (upstream_failed).
    wait_for_files >> [file_etl, api_extract]      # Day 1 and Day 2 do not need each other
    # Tasks are added to this line one by one:
    #   wait_for_files >> [file_etl, api_extract] >> spark_bronze >> spark_silver >> spark_gold
    #                  >> dbt_build >> quality_summary >> notify
