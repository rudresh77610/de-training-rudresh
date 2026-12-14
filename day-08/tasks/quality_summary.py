"""Data quality summary for one run date. Used by the quality_summary task.

It reads what the earlier tasks left behind and puts it in one short report:
  - dbt build results     (day-07/retailco_dbt/target/run_results.json)
  - dbt freshness results (day-07/retailco_dbt/target/sources.json)
  - API loads of the day  (table etl_run_log in PostgreSQL)
  - Day 1 clean files     (day-01/output/clean/country=*/dt=<date>/)

The report is saved as reports/quality_<date>.json. If something is wrong, the task FAILS,
so the notify task does not say "OK" and the alert goes out.
"""
import glob
import json
import os


def summarise_dbt_results(path):
    # counts of pass / fail / error / skipped ... for the models, tests and the unit test
    counts = {}
    if not os.path.exists(path):
        return {"found": False, "counts": counts, "problems": 1}
    with open(path) as f:
        data = json.load(f)
    for result in data.get("results", []):
        status = result.get("status", "unknown")
        counts[status] = counts.get(status, 0) + 1
    problems = counts.get("fail", 0) + counts.get("error", 0) + counts.get("runtime error", 0)
    return {"found": True, "counts": counts, "problems": problems}


def summarise_freshness(path):
    counts = {}
    if not os.path.exists(path):
        return {"found": False, "counts": counts, "problems": 1}
    with open(path) as f:
        data = json.load(f)
    for result in data.get("results", []):
        status = result.get("status", "unknown")
        counts[status] = counts.get(status, 0) + 1
    problems = counts.get("error", 0) + counts.get("runtime error", 0)
    return {"found": True, "counts": counts, "problems": problems}


def summarise_api_runs(rows):
    # rows: (source, status, extracted, loaded, rejected) from etl_run_log
    total = {"extracted": 0, "loaded": 0, "rejected": 0}
    problems = 0
    for source, status, extracted, loaded, rejected in rows:
        total["extracted"] += extracted or 0
        total["loaded"] += loaded or 0
        total["rejected"] += rejected or 0
        if status != "success":
            problems += 1
    return {"runs": len(rows), "totals": total, "problems": problems}


def count_day1_files(day01_folder, date_nodash):
    pattern = os.path.join(day01_folder, "output", "clean", "country=*", "dt=" + date_nodash, "sales.parquet")
    return len(glob.glob(pattern))


def read_api_rows(ds):
    # Only runs of this date. The api_extract task names its runs  airflow_<date>_<country>_<source>.
    import psycopg2
    conn = psycopg2.connect(host=os.getenv("DB_HOST", "localhost"), port=os.getenv("DB_PORT", "5432"),
                            dbname=os.getenv("DB_NAME", "retailco"), user=os.getenv("DB_USER", ""),
                            password=os.getenv("DB_PASSWORD", ""))
    cur = conn.cursor()
    # the newest log row of every run_id (a retried task writes more than one row)
    cur.execute("""SELECT source, status, records_extracted, records_loaded, records_rejected
                   FROM (SELECT DISTINCT ON (run_id, source) * FROM etl_run_log
                         WHERE run_id LIKE %s ORDER BY run_id, source, id DESC) latest""",
                ("airflow_" + ds + "_%",))
    rows = cur.fetchall()
    conn.close()
    return rows


def build_summary(ds, dbt_build, freshness, api, day1_files):
    problems = []
    if dbt_build["problems"]:
        problems.append("dbt build: " + str(dbt_build["problems"]) + " model(s) or test(s) failed, or no results file")
    if freshness["problems"]:
        problems.append("dbt freshness: " + str(freshness["problems"]) + " source(s) too old, or no results file")
    if api["runs"] == 0:
        problems.append("API: no extract run was logged for this date")
    if api["problems"]:
        problems.append("API: " + str(api["problems"]) + " run(s) did not end with status success")
    if day1_files == 0:
        problems.append("Day 1: no clean Parquet file for this date")
    return {"date": ds, "ok": len(problems) == 0, "problems": problems, "dbt_build": dbt_build,
            "freshness": freshness, "api": api, "day1_clean_files": day1_files}


def format_summary(summary):
    api = summary["api"]["totals"]
    lines = [
        "RetailCo daily run for " + summary["date"] + ": " + ("OK" if summary["ok"] else "PROBLEMS FOUND"),
        "  dbt build:    " + json.dumps(summary["dbt_build"]["counts"]),
        "  freshness:    " + json.dumps(summary["freshness"]["counts"]),
        "  API:          extracted " + str(api["extracted"]) + ", loaded " + str(api["loaded"])
        + ", rejected " + str(api["rejected"]) + " (" + str(summary["api"]["runs"]) + " runs)",
        "  Day 1 files:  " + str(summary["day1_clean_files"]) + " clean Parquet file(s)",
    ]
    for problem in summary["problems"]:
        lines.append("  PROBLEM: " + problem)
    return "\n".join(lines)


def run(ds, repo="/opt/airflow/repo"):
    target = os.path.join(repo, "day-07", "retailco_dbt", "target")
    summary = build_summary(
        ds,
        summarise_dbt_results(os.path.join(target, "run_results.json")),
        summarise_freshness(os.path.join(target, "sources.json")),
        summarise_api_runs(read_api_rows(ds)),
        count_day1_files(os.path.join(repo, "day-01"), ds.replace("-", "")),
    )
    reports = os.path.join(repo, "day-08", "reports")
    os.makedirs(reports, exist_ok=True)
    with open(os.path.join(reports, "quality_" + ds + ".json"), "w") as f:
        json.dump(summary, f, indent=2)
    return summary
