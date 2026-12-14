# Tests for the DAG itself: it loads, the order is right, the freshness check is a gate,
# every task has retries and a timeout, and no secret is written in the code.
import os
import re
from datetime import timedelta

import pytest

pytest.importorskip("airflow")

from airflow.models import DagBag

HERE = os.path.dirname(os.path.abspath(__file__))
DAY08 = os.path.abspath(os.path.join(HERE, ".."))


@pytest.fixture(scope="module")
def dag():
    bag = DagBag(dag_folder=os.path.join(DAY08, "dags"))
    assert bag.import_errors == {}
    return bag.dags["retailco_daily"]


def test_all_tasks_are_there(dag):
    assert set(dag.task_ids) == {
        "wait_for_files", "file_etl", "api_extract", "spark_bronze", "spark_silver", "spark_gold",
        "dbt_load_raw", "dbt_freshness", "dbt_build", "quality_summary", "notify"}


def test_order_of_the_tasks(dag):
    up = lambda name: set(dag.get_task(name).upstream_task_ids)
    assert up("file_etl") == {"wait_for_files"}
    assert up("api_extract") == {"wait_for_files"}
    assert up("spark_bronze") == {"file_etl", "api_extract"}
    assert up("spark_silver") == {"spark_bronze"}
    assert up("spark_gold") == {"spark_silver"}
    assert up("dbt_load_raw") == {"spark_gold"}
    assert up("dbt_freshness") == {"dbt_load_raw"}
    assert up("dbt_build") == {"dbt_freshness"}
    assert up("quality_summary") == {"dbt_build"}
    assert up("notify") == {"quality_summary"}


def test_freshness_gates_everything_after_it(dag):
    downstream = dag.get_task("dbt_freshness").get_flat_relative_ids(upstream=False)
    assert {"dbt_build", "quality_summary", "notify"} <= set(downstream)
    # and the gate task uses the dbt command that fails when a source is too old
    assert dag.get_task("dbt_freshness").command == ["dbt", "source", "freshness"]


def test_api_extract_is_mapped_once_per_country(dag):
    task = dag.get_task("api_extract")
    assert task.is_mapped
    commands = task.expand_input.value["bash_command"]
    assert [c.rsplit(" ", 1)[1] for c in commands] == ["IN", "AE", "SA"]


def test_schedule_catchup_and_one_run_at_a_time(dag):
    assert dag.schedule == "0 6 * * *"
    assert dag.catchup is True
    assert dag.max_active_runs == 1


def test_every_task_has_retries_a_timeout_and_alerts(dag):
    for task in dag.tasks:
        assert task.execution_timeout is not None, task.task_id
        assert task.execution_timeout <= timedelta(hours=5), task.task_id
        assert task.on_failure_callback, task.task_id
        assert task.on_retry_callback, task.task_id
        if task.task_id != "wait_for_files":
            assert task.retries == 2, task.task_id
            assert task.retry_delay > timedelta(0), task.task_id


def test_no_secret_is_written_in_the_code():
    suspicious = [r"hooks\.slack\.com/services", r"xox[bap]-", r"password\s*=\s*['\"][^'\"]+['\"]",
                  r"secret\s*=\s*['\"][^'\"]+['\"]", r"AKIA[0-9A-Z]{16}"]
    for folder in ["dags", "tasks"]:
        for name in os.listdir(os.path.join(DAY08, folder)):
            if not name.endswith(".py"):
                continue
            text = open(os.path.join(DAY08, folder, name)).read()
            for pattern in suspicious:
                assert not re.search(pattern, text, re.I), name + " matches " + pattern
