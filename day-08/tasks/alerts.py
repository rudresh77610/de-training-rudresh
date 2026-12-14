"""Failure and retry alerts for the retailco_daily DAG.

Airflow calls these when a task fails or is about to retry (on_failure_callback, on_retry_callback).
Every alert says: which DAG, which task, which logical date, which try, and a link to the log.

Where the alert goes:
  1. the Airflow task log          (always)
  2. reports/alerts.log            (always, a plain text file you can open)
  3. Slack                         (only if the environment variable SLACK_WEBHOOK_URL is set)

The webhook is a secret: it lives in the environment (.env), never in code.
"""
import logging
import os
from datetime import datetime

log = logging.getLogger("airflow.task")

BASE_URL = os.environ.get("AIRFLOW_BASE_URL", "http://localhost:8080")
ALERT_LOG_FILE = os.environ.get("ALERT_LOG_FILE", "/opt/airflow/repo/day-08/reports/alerts.log")


def log_link(ti):
    # The page of this task in the Airflow 3 UI.
    link = BASE_URL + "/dags/" + str(ti.dag_id) + "/runs/" + str(ti.run_id) + "/tasks/" + str(ti.task_id)
    map_index = getattr(ti, "map_index", -1)
    if map_index is not None and map_index >= 0:
        link = link + "/mapped/" + str(map_index)
    return link + "?try_number=" + str(getattr(ti, "try_number", 1))


def build_message(kind, context):
    ti = context["task_instance"]
    logical_date = context.get("ds") or str(context.get("logical_date"))
    task_name = str(ti.task_id)
    map_index = getattr(ti, "map_index", -1)
    if map_index is not None and map_index >= 0:
        task_name = task_name + "[" + str(map_index) + "]"
    error = context.get("exception")
    lines = [
        "RETAILCO ALERT: task " + kind,
        "  DAG:           " + str(ti.dag_id),
        "  Task:          " + task_name,
        "  Logical date:  " + str(logical_date),
        "  Try:           " + str(getattr(ti, "try_number", "?")),
        "  Error:         " + (str(error)[:300] if error else "(none given)"),
        "  Log:           " + log_link(ti),
    ]
    return "\n".join(lines)


def send(text):
    log.error(text)
    try:
        os.makedirs(os.path.dirname(ALERT_LOG_FILE), exist_ok=True)
        with open(ALERT_LOG_FILE, "a") as f:
            f.write(datetime.now().strftime("%Y-%m-%d %H:%M:%S") + "\n" + text + "\n\n")
    except OSError as error:
        log.warning("could not write the alert file: %s", error)

    webhook = os.environ.get("SLACK_WEBHOOK_URL")
    if webhook:
        try:
            import requests
            requests.post(webhook, json={"text": text}, timeout=10)
        except Exception as error:               # an alert must never break the task
            log.warning("could not send the Slack alert: %s", error)


def alert_failure(context):
    send(build_message("FAILED (no more retries)", context))


def alert_retry(context):
    send(build_message("FAILED, will retry", context))
