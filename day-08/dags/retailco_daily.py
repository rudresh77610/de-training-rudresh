"""RetailCo daily DAG (Airflow 3).

  wait_for_files
        |
        +--> file_etl (Day 1, container)
        +--> api_extract x3 (Day 2, one per country IN / AE / SA)
                 |
        spark_bronze -> spark_silver -> spark_gold      (Day 5, containers)
                 |
        dbt_load_raw -> dbt_freshness -> dbt_build      (Day 7, containers)
                 |                |
                 |        the freshness check is a GATE: if a source is too old,
                 |        dbt_build, quality_summary and notify do NOT run
        quality_summary -> notify

SECRETS: no password, token or webhook is written in this file. They come from environment
variables (day-08/.env, read by docker compose). See .env.example.
"""
import os
from datetime import timedelta

import pendulum
from airflow.providers.docker.operators.docker import DockerOperator
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.sensors.filesystem import FileSensor
from airflow.sdk import DAG, task
from docker.types import Mount

from tasks.alerts import alert_failure, alert_retry

COUNTRIES = ["IN", "AE", "SA"]

# Two views of the same repository folder:
#   REPO       the path INSIDE the Airflow containers
#   HOST_REPO  the path ON YOUR COMPUTER. Docker runs there, so the task containers need this one.
REPO = "/opt/airflow/repo"
HOST_REPO = os.environ.get("HOST_REPO_DIR", "/path/to/de-training-rudresh")

# 600 seconds in real life. For a demo, set RETRY_DELAY_SECONDS=10 in .env.
RETRY_DELAY = int(os.environ.get("RETRY_DELAY_SECONDS", "600"))

# Rules that every task gets (a task can change them for itself).
default_args = {
    "owner": "rudresh",
    "retries": 2,                                            # try again 2 times before the task is failed
    "retry_delay": timedelta(seconds=RETRY_DELAY),           # wait between tries
    "execution_timeout": timedelta(hours=2),                 # a task running longer than 2 hours is stopped
    "on_retry_callback": alert_retry,                        # alert when a try failed and a retry is coming
    "on_failure_callback": alert_failure,                    # alert when the task is finally failed
}


def bind(folder, target, read_only=False):
    # a folder of your computer, shown inside a task container
    return Mount(source=HOST_REPO + "/" + folder, target=target, type="bind", read_only=read_only)


def container(task_id, image, command, mounts, working_dir, environment=None, timeout_hours=2):
    # one task = one container. It starts, runs the command, and is removed when it ends OK.
    return DockerOperator(
        task_id=task_id,
        image=image,
        command=command,
        mounts=mounts,
        working_dir=working_dir,
        environment=environment or {},
        docker_url="unix://var/run/docker.sock",
        mount_tmp_dir=False,
        auto_remove="success",
        execution_timeout=timedelta(hours=timeout_hours),
    )


with DAG(
    dag_id="retailco_daily",
    description="RetailCo: files -> API -> Spark -> dbt (freshness gate) -> quality -> notify",
    schedule="0 6 * * *",                                            # every day at 06:00
    start_date=pendulum.datetime(2026, 12, 14, tz="Asia/Kolkata"),   # the first day it should run
    catchup=True,                  # if Airflow was down, it runs the days it missed (one by one)
    max_active_runs=1,             # one run at a time, so old days do not run on top of each other
    default_args=default_args,
    tags=["retailco"],
) as dag:

    # 1. Wait until the day's file exists. {{ ds_nodash }} is the run date, like 20261214.
    #    If it never comes, the run FAILS after 4 hours. It never goes on with old files.
    wait_for_files = FileSensor(
        task_id="wait_for_files",
        filepath=REPO + "/day-01/data/sales_orders_{{ ds_nodash }}.csv",
        poke_interval=300,
        timeout=4 * 60 * 60,
        mode="reschedule",         # free the worker between looks
        retries=0,                 # a retry would only wait 4 more hours
        execution_timeout=timedelta(hours=5),
    )

    # 2a. Day 1 file ETL, as a container. The folders that must SURVIVE the container are mounted.
    file_etl = container(
        "file_etl", "retailco-etl:latest", "--date {{ ds }}",
        mounts=[
            bind("day-01/data", "/app/data", read_only=True),
            bind("day-01/output", "/app/output"),
            bind("day-01/analytics/output", "/app/analytics/output"),     # the star schema grows day by day
            bind("day-01/validate/rejected", "/app/validate/rejected"),
            bind("day-01/transform/rejected", "/app/transform/rejected"),
            bind("day-01/ingest/bad_rows", "/app/ingest/bad_rows"),
        ],
        working_dir="/app",
    )

    # 2b. Day 2 API extract: dynamic task mapping, one task per country. They run side by side,
    #     and one failing country can be retried alone. Same date + country = same result.
    api_extract = BashOperator.partial(
        task_id="api_extract",
        env={"API_PROJECT": REPO + "/day-02", "RAW_DIR": REPO + "/day-08/raw"},
        append_env=True,           # keep the secrets that come from the environment
    ).expand(
        bash_command=["python3 " + REPO + "/day-08/tasks/api_extract.py {{ ds }} " + country for country in COUNTRIES],
    )

    # 3. Day 5 Spark, one container per layer. Storage is the local folder day-05/lakehouse.
    spark_mounts = [bind("day-05", "/app/day-05"), bind("day-08/tasks", "/app/day-08/tasks", read_only=True)]
    spark_env = {"PIPELINE_STORAGE": "local", "DAY05_DIR": "/app/day-05"}

    spark_bronze = container(
        "spark_bronze", "retailco-spark:latest",
        ["sh", "-c", "python /app/day-08/tasks/clear_bronze.py && python -m bronze.bronze_ingest"],
        spark_mounts, "/app/day-05", spark_env)      # clear first: running it twice does not double Bronze
    spark_silver = container(
        "spark_silver", "retailco-spark:latest",
        ["sh", "-c", "python -m silver.silver_masters && python -m silver.silver_orders"],
        spark_mounts, "/app/day-05", spark_env)
    spark_gold = container(
        "spark_gold", "retailco-spark:latest", ["python", "-m", "gold.gold_build"],
        spark_mounts, "/app/day-05", spark_env)

    # 4. Day 7 dbt on DuckDB, one container per step.
    dbt_mounts = [
        bind("day-07/retailco_dbt", "/app/day-07/retailco_dbt"),
        bind("day-05/output", "/app/day-05/output"),     # the raw files that load_raw reads
    ]
    dbt_dir = "/app/day-07/retailco_dbt"

    dbt_load_raw = container(
        "dbt_load_raw", "retailco-dbt:latest",
        ["sh", "-c", "python prepare_jsonl.py && dbt run-operation load_raw && dbt seed"],
        dbt_mounts, dbt_dir)
    # THE GATE: dbt source freshness exits with an error when a source is older than its error_after.
    # Then this task fails, and every task after it is skipped (upstream_failed).
    dbt_freshness = container(
        "dbt_freshness", "retailco-dbt:latest", ["dbt", "source", "freshness"],
        dbt_mounts, dbt_dir)
    dbt_build = container(
        "dbt_build", "retailco-dbt:latest", ["dbt", "build"],
        dbt_mounts, dbt_dir)

    # 5. Data quality summary: collect the results of dbt, the API and Day 1. Fails if something is wrong.
    @task
    def quality_summary(ds=None):
        from tasks.quality_summary import run, format_summary
        summary = run(ds, REPO)
        text = format_summary(summary)
        print(text)
        if not summary["ok"]:
            raise ValueError("Data quality problems found for " + ds + ":\n" + text)
        return text

    # 6. Notify: tell people the run is done and what it did. (A failure is told by the alert callbacks.)
    @task
    def notify(text):
        from tasks.alerts import send
        send("RETAILCO daily run finished\n" + text)

    summary = quality_summary()

    # ORDER OF THE TASKS. Each arrow means "start only after the left task SUCCEEDED".
    # If one task fails, every task on its right is skipped (upstream_failed).
    wait_for_files >> [file_etl, api_extract]            # Day 1 and Day 2 do not need each other
    [file_etl, api_extract] >> spark_bronze >> spark_silver >> spark_gold
    spark_gold >> dbt_load_raw >> dbt_freshness >> dbt_build >> summary
    notify(summary)
