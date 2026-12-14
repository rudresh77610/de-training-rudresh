# Tests for the helper scripts: alerts, quality summary, API day window.
import json
import os

import pytest

from tasks import alerts, quality_summary


class FakeTask:
    dag_id = "retailco_daily"
    task_id = "api_extract"
    run_id = "scheduled__2026-12-14T00:30:00+00:00"
    try_number = 2
    map_index = 1


def make_context():
    return {"task_instance": FakeTask(), "ds": "2026-12-14", "exception": ValueError("API is down")}


# ---------- alerts ----------

def test_alert_message_has_dag_task_date_and_log_link():
    text = alerts.build_message("FAILED", make_context())
    assert "retailco_daily" in text
    assert "api_extract[1]" in text                 # the mapped task shows its number
    assert "2026-12-14" in text
    assert "API is down" in text
    assert "/dags/retailco_daily/runs/" in text and "/tasks/api_extract/mapped/1" in text
    assert "try_number=2" in text


def test_alert_goes_to_the_file_and_to_slack(tmp_path, monkeypatch):
    monkeypatch.setattr(alerts, "ALERT_LOG_FILE", str(tmp_path / "alerts.log"))
    monkeypatch.setenv("SLACK_WEBHOOK_URL", "https://hooks.example.test/abc")
    sent = []
    import requests
    monkeypatch.setattr(requests, "post", lambda url, json=None, timeout=None: sent.append((url, json)))
    alerts.alert_failure(make_context())
    assert "no more retries" in (tmp_path / "alerts.log").read_text()
    assert sent and "api_extract" in sent[0][1]["text"]


def test_a_broken_slack_never_breaks_the_task(tmp_path, monkeypatch):
    monkeypatch.setattr(alerts, "ALERT_LOG_FILE", str(tmp_path / "alerts.log"))
    monkeypatch.setenv("SLACK_WEBHOOK_URL", "https://hooks.example.test/abc")
    import requests

    def boom(*args, **kwargs):
        raise RuntimeError("no network")
    monkeypatch.setattr(requests, "post", boom)
    alerts.alert_retry(make_context())              # must not raise
    assert "will retry" in (tmp_path / "alerts.log").read_text()


# ---------- quality summary ----------

def write(path, data):
    path.write_text(json.dumps(data))
    return str(path)


def test_dbt_results_count_the_failures(tmp_path):
    path = write(tmp_path / "run_results.json",
                 {"results": [{"status": "success"}, {"status": "pass"}, {"status": "pass"}, {"status": "fail"}]})
    result = quality_summary.summarise_dbt_results(path)
    assert result["counts"] == {"success": 1, "pass": 2, "fail": 1}
    assert result["problems"] == 1


def test_missing_dbt_file_is_a_problem(tmp_path):
    assert quality_summary.summarise_dbt_results(str(tmp_path / "nope.json"))["problems"] == 1


def test_freshness_error_is_a_problem_but_warn_is_not(tmp_path):
    warn = write(tmp_path / "a.json", {"results": [{"status": "pass"}, {"status": "warn"}]})
    error = write(tmp_path / "b.json", {"results": [{"status": "pass"}, {"status": "error"}]})
    assert quality_summary.summarise_freshness(warn)["problems"] == 0
    assert quality_summary.summarise_freshness(error)["problems"] == 1


def test_api_runs_are_added_up():
    rows = [("orders", "success", 10, 9, 1), ("customers", "failed", 0, 0, 0)]
    result = quality_summary.summarise_api_runs(rows)
    assert result["totals"] == {"extracted": 10, "loaded": 9, "rejected": 1}
    assert result["problems"] == 1


def test_day1_files_are_counted(tmp_path):
    for country in ["IN", "AE"]:
        folder = tmp_path / "day-01" / "output" / "clean" / ("country=" + country) / "dt=20261214"
        folder.mkdir(parents=True)
        (folder / "sales.parquet").write_text("x")
    assert quality_summary.count_day1_files(str(tmp_path / "day-01"), "20261214") == 2
    assert quality_summary.count_day1_files(str(tmp_path / "day-01"), "20261215") == 0


def test_summary_is_ok_only_when_everything_is_ok():
    good_dbt = {"found": True, "counts": {"pass": 5}, "problems": 0}
    good_api = {"runs": 6, "totals": {"extracted": 5, "loaded": 5, "rejected": 0}, "problems": 0}
    ok = quality_summary.build_summary("2026-12-14", good_dbt, good_dbt, good_api, 3)
    assert ok["ok"] and ok["problems"] == []
    assert "OK" in quality_summary.format_summary(ok)

    bad = quality_summary.build_summary("2026-12-14", {"found": True, "counts": {"fail": 1}, "problems": 1},
                                        good_dbt, {"runs": 0, "totals": good_api["totals"], "problems": 0}, 0)
    assert not bad["ok"]
    assert len(bad["problems"]) == 3                 # dbt, no API run, no Day 1 file
    assert "PROBLEMS FOUND" in quality_summary.format_summary(bad)


# ---------- API task: one day, one country ----------

class FakeClient:
    # an API with 3 records on the day, 1 before it and 1 after it, 2 per page
    def __init__(self):
        self.pages_asked = 0
        self.records = [
            {"order_id": "A", "updated_at": "2026-12-13T23:59:59", "country_code": "IN"},
            {"order_id": "B", "updated_at": "2026-12-14T00:00:00", "country_code": "IN"},
            {"order_id": "C", "updated_at": "2026-12-14T10:00:00", "country_code": " ae "},
            {"order_id": "D", "updated_at": "2026-12-14T23:59:59", "country_code": "SA"},
            {"order_id": "E", "updated_at": "2026-12-15T00:00:00", "country_code": "IN"},
        ]

    def get(self, path, params):
        self.pages_asked += 1
        found = [r for r in self.records if r["updated_at"] > params["updated_after"]]
        size = 2
        start = (params["page"] - 1) * size
        return {"data": found[start:start + size], "total_pages": max(1, -(-len(found) // size))}


@pytest.fixture
def api_extract():
    pytest.importorskip("psycopg2")
    pytest.importorskip("pydantic")
    pytest.importorskip("dotenv")
    from tasks import api_extract as module
    return module


def test_only_the_records_of_the_day_are_pulled(api_extract):
    from datetime import datetime, timedelta
    start = datetime(2026, 12, 14)
    records = api_extract.pull_one_day(FakeClient(), "orders", start, start + timedelta(days=1))
    assert [r["order_id"] for r in records] == ["B", "C", "D"]      # not A (before) and not E (after)
    # the same call again gives the same answer
    again = api_extract.pull_one_day(FakeClient(), "orders", start, start + timedelta(days=1))
    assert records == again


def test_each_country_gets_its_own_records(api_extract):
    records = FakeClient().records
    ids = lambda country: sorted(r["order_id"] for r in api_extract.only_this_country(records, country))
    assert ids("IN") == ["A", "B", "E"]
    assert ids("AE") == ["C"]              # " ae " is cleaned to AE
    assert ids("SA") == ["D"]
    bad = [{"order_id": "X", "country_code": "XX"}, {"order_id": "Y"}]
    # an unknown or missing country is kept, so the check can reject it (and it is not lost)
    assert len(api_extract.only_this_country(bad, "IN")) == 2
