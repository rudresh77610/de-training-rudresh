# Day 8: scheduled, monitored and recoverable daily run (Airflow 3 + Docker)

RetailCo ran its pipelines by hand, in the right order. When the API was down, the morning reports quietly showed yesterday's numbers.
This folder runs Day 1, Day 2, Day 5 and Day 7 as **one Airflow 3 DAG, `retailco_daily`**, every day at 06:00 (India time). If a step fails, the steps after it do not run, an alert goes out, and the run can be repeated safely.

```mermaid
flowchart LR
  A[wait_for_files<br/>sensor] --> B[file_etl<br/>Day 1, container]
  A --> C["api_extract x3<br/>Day 2: IN, AE, SA"]
  B --> D[spark_bronze]
  C --> D
  D --> E[spark_silver] --> F[spark_gold]
  F --> G[dbt_load_raw] --> H{{"dbt_freshness<br/>GATE"}} --> I[dbt_build]
  I --> J[quality_summary] --> K[notify]
```

## What each task does
| Task | What it does | Runs as |
|---|---|---|
| `wait_for_files` | Waits for `day-01/data/sales_orders_<date>.csv`. Looks every 5 minutes. After 4 hours it **fails** (it never goes on with old files). | sensor |
| `file_etl` | Day 1 file ETL for the date. Writes clean Parquet and the star schema. | container `retailco-etl` |
| `api_extract` | Day 2 API load for the date. **One task per country** (IN, AE, SA), made by dynamic task mapping. | Python in Airflow |
| `spark_bronze`, `spark_silver`, `spark_gold` | Day 5 lakehouse: Bronze, Silver, Gold (Delta Lake, local folder). | container `retailco-spark` |
| `dbt_load_raw` | Loads the raw files into DuckDB and the seeds. | container `retailco-dbt` |
| `dbt_freshness` | **The gate.** `dbt source freshness`. If a source is older than its `error_after`, the task fails and nothing after it runs. | container `retailco-dbt` |
| `dbt_build` | Day 7 models, snapshot, tests and the unit test. | container `retailco-dbt` |
| `quality_summary` | One report: dbt results, freshness, API loads, Day 1 files. **Fails** if something is wrong. Saved in `reports/quality_<date>.json`. | Python in Airflow |
| `notify` | Sends "run finished" with the summary (log, `reports/alerts.log`, Slack if set). | Python in Airflow |

Every task has **2 retries**, a retry delay (10 minutes) and an **execution timeout** (2 hours; the sensor 5 hours).
The schedule is `0 6 * * *` with `catchup=True` and one run at a time, so after downtime Airflow runs the missed days one by one.

## Files
```
day-08/
├── dags/retailco_daily.py        the DAG
├── tasks/
│   ├── api_extract.py            Day 2 API load for one day and one country
│   ├── clear_bronze.py           makes Bronze safe to run again (Day 5 is not changed)
│   ├── quality_summary.py        the quality report
│   └── alerts.py                 failure and retry alerts
├── airflow/Dockerfile            the Airflow image
├── images/spark/Dockerfile       image for the Spark tasks
├── images/dbt/Dockerfile         image for the dbt tasks
├── docker-compose.yaml           Airflow 3 (api-server, scheduler, dag-processor, database)
├── .env.example, setup_env.sh    settings and secrets (make .env)
├── tests/                        18 pytest tests (also run in CI)
├── requirements.txt              packages for the tests
└── screenshots/                  DAG graph and green CI run (see the end)
```
The Day 1 ETL has its own `Dockerfile` in `day-01/`. The CI workflow is `.github/workflows/ci.yml` at the root.

## Setup (once)
You need Docker Desktop (give it **8 GB memory or more**: Spark uses 6 GB), Python 3, PostgreSQL with the database `retailco`, and the Day 5 data.

1. Make the data once (3 GB): `cd day-05 && python3 generate_retail_data.py`.
2. Make the settings: `cd day-08 && bash setup_env.sh`. It makes `.env` and fills in the passwords. Open `.env` and check `DB_USER`.
3. Build the images (the first time takes a few minutes): `docker compose --profile images build`
4. Start Airflow: `docker compose up -d --build`
5. Open http://localhost:8080 (no login, this computer only).

The Day 2 API and PostgreSQL run **on your Mac**, not in Docker. Start the API before a run:
```
cd day-02 && python3 mock_api/app.py
```
It listens on 127.0.0.1. On a Mac the containers reach it through `host.docker.internal`. On Linux, start it on all addresses:
`python3 -c "import sys, uvicorn; sys.path.insert(0, 'mock_api'); from app import app; uvicorn.run(app, host='0.0.0.0', port=8000)"`

## Run it
The DAG starts paused. In the UI, switch `retailco_daily` on. Or in a terminal (from `day-08`):
```
docker compose exec airflow-scheduler airflow dags unpause retailco_daily
docker compose exec airflow-scheduler airflow dags trigger retailco_daily --logical-date 2026-12-08T06:00:00+05:30
```
`--logical-date` is the day to process. The file `day-01/data/sales_orders_20261208.csv` must exist.

## Demo 1: a failing API task, the retry and the alert
1. In `.env` set `RETRY_DELAY_SECONDS=10`, then `docker compose up -d` (so the demo does not wait 10 minutes).
2. **Do not start** the mock API (or stop it with Ctrl+C).
3. Trigger the run for 2026-12-08 (command above).
4. Watch the graph: `wait_for_files` and `file_etl` turn green. The three `api_extract` tasks turn yellow (`up_for_retry`), then red (`failed`). Everything after them turns orange (`upstream_failed`): **no Spark, no dbt, no "OK" message**.
5. The alerts are in `day-08/reports/alerts.log` and in the task log. There is one alert for each retry and one for the final failure. Each one has the **DAG, task, logical date, try number, error and a link to the log**:
```
RETAILCO ALERT: task FAILED (no more retries)
  DAG:           retailco_daily
  Task:          api_extract[0]
  Logical date:  2026-12-08
  Try:           3
  Error:         ...
  Log:           http://localhost:8080/dags/retailco_daily/runs/<run_id>/tasks/api_extract/mapped/0?try_number=3
```
6. Recover: start the API, then in the UI open the DAG run, select the failed `api_extract` tasks and press **Clear task** (with downstream). The run continues from there. Or:
   `docker compose exec airflow-scheduler airflow tasks clear retailco_daily -t api_extract -d -s 2026-12-08 -e 2026-12-08 -y`

To get the alert in Slack too, put your webhook in `.env` as `SLACK_WEBHOOK_URL` (a secret: never in code or git).

## Demo 2: backfill two days
```
docker compose exec airflow-scheduler airflow backfill create --dag-id retailco_daily \
  --from-date 2026-12-07T00:00:00+05:30 --to-date 2026-12-08T23:59:00+05:30 --dry-run
```
`--dry-run` lists the runs: 2026-12-07 and 2026-12-08. If it looks right, run it again without `--dry-run`.
Give the **times**: with a date only (`--to-date 2026-12-08`), the 06:00 run of the 8th is cut off and you get one run, not two.
The two days run one after the other. The files for both days must be in `day-01/data` (they are).
Because every task is safe to repeat (next section), the backfilled days give the same result as live runs.

## Demo 3: the freshness gate stops the DAG
In `day-07/retailco_dbt/models/staging/_sources.yml`, for `india_orders`, change `error_after: {count: 90, period: day}` to `{count: 1, period: day}`. The newest order is from 30 Nov, so the source is "too old". Run the DAG: `dbt_freshness` fails with `ERROR STALE`, and `dbt_build`, `quality_summary` and `notify` do not run. Change the value back afterwards.
(I checked this with dbt: normal limits end with exit code 0, the tight limit ends with exit code 1.)

## Idempotent: the same day twice, or days in any order
| Task | How it stays the same | Checked |
|---|---|---|
| `file_etl` | Clean Parquet goes to `country=<code>/dt=<date>/` and is replaced for that date. The star schema is rebuilt by key. | I ran it here for two dates, twice, and in both orders: the same rows. Only the audit columns `run_id` differ (they come from the clock). |
| `api_extract` | Takes only the records whose `updated_at` is inside the day and the country. Loads with an upsert by key. The raw file name has the date, so it is replaced. The watermark of Day 2 is not touched. | Unit tests with a fake API. Not run against a real database here. |
| `spark_bronze` | **Gap found in Day 5:** it appends the whole file every run, so a retry or backfill piles up copies. `clear_bronze.py` empties Bronze first (Delta keeps the history), then Day 5 loads the files once. | Not run (no Spark here). |
| `spark_silver` | `MERGE INTO` by key, newest wins. | Day 5 code. |
| `spark_gold` | Rebuilt from Silver each time (overwrite). | Day 5 code. |
| `dbt_*` | `load_raw` replaces the raw tables, the incremental model deletes and inserts by key, the snapshot adds a row only when a store changes. | I ran `dbt build` here: 102 of 102 pass. |
| `quality_summary` | Replaces the report file of the date. | Unit tests. |
| `notify` | Sends the message again if it runs again (that is what you expect). | |

Two small things I did not change, because they are in Day 1's own code: `run_id` comes from the clock, and a store change in an old day gets today's date as `valid_from`.

## Runbook: what to do when a task fails
First open the alert (`reports/alerts.log` or Slack). It names the task, the date and gives the link to the log. Then:

| Task | Why it usually fails | What to do |
|---|---|---|
| `wait_for_files` | The day's file did not arrive within 4 hours. | Check `day-01/data` for `sales_orders_<date>.csv`. If the file is late, put it there and clear the task. If there is no file for that day, the run stays failed on purpose: do **not** make a dummy file. |
| `file_etl` | A bad file, or the image `retailco-etl` is missing. | Read the container log in the task log. `docker image ls retailco-etl`. If missing: `docker compose --profile images build`. Rejected rows are in `day-01/validate/rejected`. Safe to clear and re-run. |
| `api_extract[...]` | The API is down or rate limited, PostgreSQL is not running, wrong password in `.env`. | Start the mock API. Check PostgreSQL (`psql -l`). Check `DB_USER`, `DB_PASSWORD` in `.env`. Clear only the failed country. Safe to re-run: same day, same result. |
| `spark_bronze` | Not enough memory, or the raw files are missing. | Give Docker more memory (8 GB or more). Check `day-05/output`. Safe to re-run (it clears Bronze first). |
| `spark_silver` | Bad data, or a Delta table in a half state. | Read the log. Clear this task and `spark_gold`. If Silver `order_lines` has old columns: delete `day-05/lakehouse/silver/order_lines` and re-run from `spark_bronze`. |
| `spark_gold` | Silver is missing or a memory problem. | Clear this task. Gold is rebuilt from Silver, so it is always safe. |
| `dbt_load_raw` | A raw file is missing, or `prepare_jsonl.py` cannot read a file. | Check `day-05/output`. Delete the `.jsonl` files to make them again. Safe to re-run. |
| **`dbt_freshness`** | **A source is too old. This is the gate working.** | Do not skip it. Find out why the data stopped (the file ETL, the API, the generator). Fix the source, then clear this task. Only change `error_after` if the business agrees the limit is wrong. |
| `dbt_build` | A model or test failed. | Open the log, find the failing test. The data problem must be fixed, not the test. `day-07/retailco_dbt/target/run_results.json` has the details. Clear this task after the fix. |
| `quality_summary` | One of the checks found a problem (it lists them). | Fix the named problem, then clear this task. The report is `reports/quality_<date>.json`. |
| `notify` | Slack webhook wrong or no network. | The message is still in `reports/alerts.log`. Check `SLACK_WEBHOOK_URL`. Clear to send again. |
| Any task | Stuck longer than 2 hours. | It is stopped by the timeout and retried. If it repeats, look at the machine (disk, memory). |

If Airflow was down for some days, nothing to do: with `catchup=True` it runs the missed days by itself. To redo days on purpose, use a backfill (Demo 2).
If the database of Airflow is lost: `docker compose down -v` and `docker compose up -d` (runs start again, the data folders stay).

## Secrets
No password, token or webhook is in the code. They are in `day-08/.env` (made by `setup_env.sh`, ignored by git). Compose gives them to the containers as environment variables, and the code only reads the names. A test checks that no secret is written in `dags/` or `tasks/`.

## CI (GitHub Actions)
`.github/workflows/ci.yml` runs on every pull request: **ruff**, **pytest** (Day 1, Day 2), the **Day 8 tests** (DAG loads, order, freshness gate, retries, alerts), **dbt build on DuckDB** (small data, 102 tests) and a check of the **Docker files** (`docker compose config`, build of the ETL and dbt images, a run of the Day 1 container).

## Screenshots
Add these two files after your first run (I cannot take them for you), and they show below:
- `screenshots/dag_graph.png`: the DAG graph in the Airflow UI, with all tasks green.
- `screenshots/ci_green.png`: a pull request with all CI checks green.

![DAG graph](screenshots/dag_graph.png)
![Green CI run](screenshots/ci_green.png)

## What I could not check here
There is no Docker in my workspace, so I did **not** run `docker compose`, build the images, or run Spark. What I did check, with the real Airflow 3.3.2: the DAG loads, the order of the tasks, the retry and alert on a failing task, the dates (`ds`) and the backfill dry run. I also ran the Day 1 ETL and dbt (including the freshness gate) on real data. The first full run on your Mac is the real test: if a task fails there, use the runbook above and send me the log.
