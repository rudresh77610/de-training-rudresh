# Loads the data warehouse retailco_data_warehouse. ONE command, ONE transaction.
#   python3 load/run_load.py
#   python3 load/run_load.py --batch-id batch_001        (the same batch again changes nothing)
#
# What it does:
#   1. creates the database if it is missing, and copies the source tables from retailco_database to temp CSV files
#   2. writes ONE psql script: create the tables, fill the stage tables, run the steps in load/sql
#   3. runs it with psql --single-transaction. If anything fails, everything is rolled back.
#   4. writes a simple log to logs/dwh_load_log_<date>.txt
# Needs: the psql command and Python 3. Reading the Parquet files needs pandas and pyarrow (the file pipeline uses them too).

import argparse
import glob
import os
import subprocess
import sys
import tempfile
import time
from datetime import datetime

here = os.path.dirname(os.path.abspath(__file__))
project = os.path.abspath(os.path.join(here, ".."))

parser = argparse.ArgumentParser()
parser.add_argument("--batch-id", default="batch_" + datetime.now().strftime("%Y%m%d_%H%M%S"))
parser.add_argument("--source-db", default=os.getenv("SOURCE_DB", "retailco_database"))
parser.add_argument("--target-db", default=os.getenv("TARGET_DB", "retailco_data_warehouse"))
parser.add_argument("--data-dir", default=os.getenv("DATA_DIR", os.path.join(project, "data")))
# the clean sales come straight from the Parquet files of the file pipeline (Day 1), not from the raw files
parser.add_argument("--parquet-dir", default=os.getenv("PARQUET_DIR", os.path.join(project, "..", "day-01", "output", "clean")))
# only for the tests: take clean_sales from the source database instead of from Parquet files
parser.add_argument("--clean-from-db", action="store_true")
args = parser.parse_args()
batch_id = args.batch_id

# ---- the log: every message goes to the screen and to logs/dwh_load_log_<date>.txt
logs_folder = os.path.join(project, "logs")
os.makedirs(logs_folder, exist_ok=True)
log_path = os.path.join(logs_folder, "dwh_load_log_" + datetime.now().strftime("%Y%m%d") + ".txt")


def log(text):
    line = datetime.now().strftime("%Y-%m-%d %H:%M:%S") + " | " + text
    print(line)
    with open(log_path, "a") as log_file:
        log_file.write(line + "\n")


DDL_FILES = ["01_dimensions.sql", "02_staging_dimensions.sql", "03_reference.sql", "04_staging_sales.sql", "05_fact_sales.sql",
             "06_aggregates.sql", "07_batch_log.sql"]
STEPS = ["10_prepare_dimensions.sql", "11_prepare_reference.sql", "20_dim_store.sql", "21_dim_product.sql",
         "22_dim_customer.sql", "30_stage_sales.sql", "35_inferred_members.sql", "40_fact_sales.sql",
         "50_agg_sales_daily_store.sql", "51_agg_inventory_kpi.sql", "90_batch_log.sql"]

# files in the data folder: (stage table, columns, file name)
FROM_FILES = [
    ("stg_store_changes", "store_id, store_name, country_code, manager, region, effective_from, changed_at", "store_master_changes.csv"),
    ("stg_material_changes", "item_id, description, item_type, item_category, list_price, effective_from, changed_at", "material_master_changes.csv"),
    ("stg_inventory", "snapshot_date, store_id, item_id, on_hand_qty", "inventory_snapshot.csv"),
]
# tables in the source database: (stage table, columns, query in the source database, label for source_file)
FROM_DATABASE = [
    ("stg_api_orders",
     "order_id, customer_id, order_date, quantity, country_code, store_id, item_id, item_price, status, src_updated_at, channel, run_id",
     "SELECT order_id, customer_id, order_date, quantity, country_code, store_id, item_id, item_price, status, updated_at, channel, run_id FROM orders",
     "retailco_database.orders"),
    ("stg_api_customers",
     "customer_id, customer_name, email, phone, country_code, city_name, signup_date, src_updated_at, run_id",
     "SELECT customer_id, customer_name, email, phone, country_code, city_name, signup_date, updated_at, run_id FROM customers",
     "retailco_database.customers"),
    ("stg_country_ref", "country_code, currency_code, timezone",
     "SELECT country_code, currency_code, timezone FROM country_ref", "retailco_database.country_ref"),
    ("stg_currency_rates", "rate_date, currency_code, usd_per_unit",
     "SELECT rate_date, currency_code, usd_per_unit FROM currency_rates", "retailco_database.currency_rates"),
]
CLEAN_COLUMNS = "order_id, order_date, quantity, country_code, store_id, city_name, item_id, item_type, item_category, item_price, run_id, src_updated_at"
CLEAN_FROM_DB = ("stg_clean_sales", CLEAN_COLUMNS,
                 "SELECT order_id, order_date, quantity, country_code, store_id, city_name, item_id, item_type, item_category, item_price, run_id, updated_at FROM clean_sales",
                 "retailco_database.clean_sales")
TABLES = ["dim_date", "dim_store", "dim_product", "dim_customer", "fact_sales", "agg_sales_daily_store", "agg_inventory_kpi"]


def psql(database, extra, quiet_fail=False):
    command = ["psql", "-X", "-q", "-v", "ON_ERROR_STOP=1", "-d", database] + extra
    result = subprocess.run(command, capture_output=True, text=True)
    if result.returncode != 0 and not quiet_fail:
        log("ERROR psql failed: " + " ".join(command) + " | " + result.stderr.strip())
        sys.exit(1)
    return result


def count_rows(table):
    # 0 when the table does not exist yet (the first run)
    result = psql(args.target_db, ["-At", "-c", "SELECT COUNT(*) FROM " + table], quiet_fail=True)
    return int(result.stdout.strip()) if result.returncode == 0 else 0


def count_lines(path):
    with open(path) as counted:
        return sum(1 for _ in counted) - 1       # minus the header


def read_clean_parquet(folder, csv_path):
    # One Parquet file per country and date: clean/country=IN/dt=20261107/sales.parquet (same reading as setup/load_postgres.py).
    import pandas as pd
    files = sorted(glob.glob(os.path.join(folder, "country=*", "dt=*", "sales.parquet")))
    if len(files) == 0:
        log("ERROR no Parquet files in " + os.path.abspath(folder) + " - run the file pipeline (day-01) first")
        sys.exit(1)
    clean = pd.concat([pd.read_parquet(path) for path in files], ignore_index=True)
    # the time the row was written is inside run_id: run_YYYYMMDD_HHMMSS
    clean["src_updated_at"] = pd.to_datetime(clean["run_id"].str.replace("run_", "", regex=False), format="%Y%m%d_%H%M%S")
    clean[CLEAN_COLUMNS.split(", ")].to_csv(csv_path, index=False)
    return len(files)


log("==== " + batch_id + " | warehouse load started | source: " + args.source_db + " | target: " + args.target_db + " ====")
started = time.time()
started_at = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

# ---- 1. the database, the change files and the source tables as CSV files
exists = psql("postgres", ["-At", "-c", "SELECT 1 FROM pg_database WHERE datname = '" + args.target_db + "'"]).stdout.strip()
if exists != "1":
    psql("postgres", ["-c", "CREATE DATABASE " + args.target_db])
    log("created the database " + args.target_db)

for _, _, file_name in FROM_FILES:
    if not os.path.exists(os.path.join(args.data_dir, file_name)):
        log("ERROR missing file: " + os.path.join(args.data_dir, file_name))
        sys.exit(1)

before = {table: count_rows(table) for table in TABLES}
temp_folder = tempfile.mkdtemp(prefix="dwh_load_")

# Copy the change files to the temp folder with clean line endings. A file with a mix of \r\n and \n
# (for example after you add a row by hand) would otherwise be refused by PostgreSQL.
clean_files = {}
for _, _, file_name in FROM_FILES:
    clean_path = os.path.join(temp_folder, file_name)
    with open(os.path.join(args.data_dir, file_name), newline=None) as source_file, open(clean_path, "w", newline="\n") as clean_file:
        for line in source_file:
            if line.strip() != "":
                clean_file.write(line.rstrip("\r\n") + "\n")
    clean_files[file_name] = clean_path
    log("read " + file_name + ": " + str(count_lines(clean_path)) + " rows")

if args.clean_from_db:
    FROM_DATABASE.insert(0, CLEAN_FROM_DB)
    clean_label = CLEAN_FROM_DB[3]
else:
    parquet_folder = os.path.abspath(args.parquet_dir)
    file_count = read_clean_parquet(parquet_folder, os.path.join(temp_folder, "stg_clean_sales.csv"))
    clean_label = "clean Parquet (" + str(file_count) + " files)"
    log("read " + clean_label + ": " + str(count_lines(os.path.join(temp_folder, "stg_clean_sales.csv"))) + " rows from " + parquet_folder)

for stage_table, columns, query, label in FROM_DATABASE:
    csv_path = os.path.join(temp_folder, stage_table + ".csv")
    psql(args.source_db, ["-c", "\\copy (" + query + ") TO '" + csv_path + "' WITH CSV HEADER"])
    log("read " + label + ": " + str(count_lines(csv_path)) + " rows")

# ---- 2. one psql script
lines = ["\\set ON_ERROR_STOP on", "SET client_min_messages = warning;"]
for name in DDL_FILES:
    lines.append("\\i " + os.path.join(project, "ddl", name))
stage_tables = [row[0] for row in FROM_FILES] + ["stg_clean_sales"] + [row[0] for row in FROM_DATABASE if row[0] != "stg_clean_sales"]
lines.append("TRUNCATE " + ", ".join(stage_tables) + ";")
for stage_table, columns, file_name in FROM_FILES:
    lines.append("\\copy " + stage_table + " (" + columns + ") FROM '" + clean_files[file_name] + "' WITH CSV HEADER")
    lines.append("UPDATE " + stage_table + " SET batch_id = :'batch_id', source_file = '" + file_name + "';")
if not args.clean_from_db:
    lines.append("\\copy stg_clean_sales (" + CLEAN_COLUMNS + ") FROM '" + os.path.join(temp_folder, "stg_clean_sales.csv") + "' WITH CSV HEADER")
    lines.append("UPDATE stg_clean_sales SET batch_id = :'batch_id', source_file = '" + clean_label + "';")
for stage_table, columns, query, label in FROM_DATABASE:
    lines.append("\\copy " + stage_table + " (" + columns + ") FROM '" + os.path.join(temp_folder, stage_table + ".csv") + "' WITH CSV HEADER")
    lines.append("UPDATE " + stage_table + " SET batch_id = :'batch_id', source_file = '" + label + "';")
for name in STEPS:
    lines.append("\\i " + os.path.join(here, "sql", name))
script_path = os.path.join(temp_folder, "run_" + batch_id + ".sql")
with open(script_path, "w") as f:
    f.write("\n".join(lines) + "\n")

# ---- 3. run it as ONE transaction
log("running the steps in one transaction: " + ", ".join(STEPS))
result = psql(args.target_db, ["--single-transaction", "-v", "batch_id=" + batch_id, "-v", "started_at=" + started_at, "-f", script_path], quiet_fail=True)
if result.returncode != 0:
    log("LOAD FAILED. Everything was rolled back. Nothing was changed in " + args.target_db)
    log("reason: " + result.stderr.strip().replace("\n", " ")[:500])
    # remember the failed batch (a separate small transaction, because the main one was rolled back)
    message = result.stderr.strip().replace("'", "''")[:2000]
    psql(args.target_db, ["-c",
         "INSERT INTO etl_batch_log (batch_id, started_at, finished_at, status, error_message, source_file) VALUES ('"
         + batch_id + "', '" + started_at + "', now(), 'failed', '" + message + "', 'load/run_load.py') "
         "ON CONFLICT (batch_id) DO UPDATE SET status = 'failed', error_message = EXCLUDED.error_message, "
         "finished_at = now(), updated_at = now()"], quiet_fail=True)
    log("==== " + batch_id + " | finished with FAILURE | " + str(round(time.time() - started, 1)) + " seconds | log file: " + log_path + " ====")
    sys.exit(1)

# ---- 4. the result in the log
for table in TABLES:
    after = count_rows(table)
    log(table.ljust(13) + " rows: " + str(after) + "  (new rows in this run: " + str(after - before[table]) + ")")
rejects = psql(args.target_db, ["-At", "-F", ": ", "-c",
    "SELECT reject_reason, COUNT(*) FROM stg_sales WHERE reject_reason IS NOT NULL GROUP BY reject_reason ORDER BY reject_reason"]).stdout.strip()
if rejects == "":
    log("rejected sales rows: 0")
else:
    for line in rejects.splitlines():
        log("rejected sales rows: " + line)
log("==== " + batch_id + " | finished OK | " + str(round(time.time() - started, 1)) + " seconds | log file: " + log_path + " ====")
