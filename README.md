# de-training-rudresh

My data engineering training project: RetailCo, one folder per day. Each folder has its own `README.md` with the details and the run commands.

| Folder | Day | What it is |
|---|---|---|
| `day-01/` | Day 1 | File ETL: ingest, validate, transform and analytics. Writes the clean Parquet files. |
| `day-02/` | Day 2 | API pipeline: loads orders and customers from a mock API into PostgreSQL (incremental, with retries and rejects). |
| `day-03/` | Day 3 | SQL analytics, file vs API reconciliation, views and a performance test. |
| `day-04/` | Day 4 | Star-schema data warehouse in PostgreSQL: SCD2 store and product history, late-arriving data, aggregates, tests and demo. |
| `day-05/` | Day 5 | Bronze, Silver and Gold lakehouse pipeline with PySpark and Delta Lake on MinIO. Needs Python 3.12 and its own venv. |
| `day-06/` | Day 6 | Spark tuning: faster Gold job, tiny files, data skew, and a Delta vs Iceberg vs Hudi comparison. Has `PERFORMANCE.md` (Spark UI screenshots are added after the runs). Uses the Day 5 venv. |
| `day-07/` | Day 7 | dbt project on DuckDB (`day-07/retailco_dbt`): staging, intermediate and marts, incremental model, snapshot (SCD2), tests, contract, macro and docs. Has its own venv (Python 3.12). |
| `day-08/` | Day 8 | Airflow 3 DAG `retailco_daily` in Docker: runs Day 1, 2, 5 and 7 daily, with a freshness gate, retries, alerts, backfill, a runbook and CI on GitHub Actions. |

## Order to run

The days build on each other and look for each other as sibling folders, so keep them side by side as they are here.

1. `day-01/`: run the file pipeline first. It creates `day-01/output/clean/` (not kept in git).
2. `day-02/`: start the mock API and run the API pipeline (database `retailco`).
3. `day-03/`: `python3 setup/load_postgres.py` builds the database `retailco_database` from Day 1 and Day 2.
4. `day-04/`: `python3 load/run_load.py` builds the warehouse `retailco_data_warehouse` from the Day 1 Parquet files and `retailco_database`.
5. `day-05/`: start MinIO, then run `python3 generate_retail_data.py`, and then Bronze, Silver and Gold (see `day-05/README.md`).
6. `day-06/`: needs the Day 5 Silver and Gold tables. Follow the quick start in `day-06/README.md`.
7. `day-07/retailco_dbt/`: needs the files in `day-05/output`. Run `bash setup.sh` there (it makes its own venv, installs dbt and builds everything). See `day-07/retailco_dbt/README.md`.
8. `day-08/`: runs everything above on a schedule. Follow `day-08/README.md` (setup, demos and the runbook).

## Notes

- `day-02/` is kept exactly as it was built, so its README still mentions the old folder names (`retailco_etl`, `Data_Engineering_Assignment`). Read them as `day-01` and this repository.
- Generated files (`output/`, logs, chunks) are not in git. They are made again when the pipelines run.
