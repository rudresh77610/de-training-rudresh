# Builds the PostgreSQL database retailco_database and loads everything the Day 3 queries need.
#   python3 setup/load_postgres.py
#
# It uses the psql command (installed with PostgreSQL), so it needs no extra Python package except
# pandas and pyarrow (already used by day-01). The connection comes from the normal PostgreSQL
# environment variables: PGHOST, PGPORT, PGUSER, PGPASSWORD. If they are not set, psql uses your Mac user.
#
# What it does (it can be run again and again, every table is emptied and loaded again):
#   1. creates the database retailco_database if it does not exist
#   2. creates the tables (ddl/*.sql) and the views (views/*.sql)
#   3. loads country_ref and currency_rates from data/*.csv
#   4. clean_sales      <- day-01/output/clean/country=*/dt=*/sales.parquet
#   5. src_file_orders  <- the raw source files day-01/data/*.csv and *.json
#   6. orders, customers, stg_api_rejects <- the API database (retailco), copied as they are
# Nothing in day-01 or in the retailco database is changed (they are only read).

import csv
import glob
import json
import os
import subprocess
import sys
import tempfile
from datetime import datetime

import pandas as pd

here = os.path.dirname(os.path.abspath(__file__))
project = os.path.abspath(os.path.join(here, ".."))
etl_folder = os.path.abspath(os.path.join(project, "..", "day-01"))
TARGET_DB = os.getenv("TARGET_DB", "retailco_database")
API_DB = os.getenv("API_DB", "retailco")

sales_columns = ["order_id", "order_date", "quantity", "country_code", "store_id",
                 "item_id", "item_type", "item_category", "item_price"]


def psql(database, *args, input_text=None):
    command = ["psql", "-X", "-q", "-v", "ON_ERROR_STOP=1", "-d", database] + list(args)
    result = subprocess.run(command, input=input_text, capture_output=True, text=True)
    if result.returncode != 0:
        print("psql failed:", " ".join(command))
        print(result.stderr)
        sys.exit(1)
    return result.stdout


def run_file(path):
    psql(TARGET_DB, "-f", path)


def copy_csv_into(table, columns, csv_path):
    psql(TARGET_DB, "-c", "TRUNCATE " + table)
    psql(TARGET_DB, "-c", "\\copy " + table + " (" + ", ".join(columns) + ") FROM '" + csv_path + "' WITH CSV HEADER")


def count(table):
    return psql(TARGET_DB, "-At", "-c", "SELECT COUNT(*) FROM " + table).strip()


# ---- 1. the database ----
exists = psql("postgres", "-At", "-c", "SELECT 1 FROM pg_database WHERE datname = '" + TARGET_DB + "'").strip()
if exists != "1":
    psql("postgres", "-c", "CREATE DATABASE " + TARGET_DB)
    print("Created the database", TARGET_DB)

# ---- 2. tables ----
for name in ["country_ref", "currency_rates", "clean_sales", "src_file_orders", "api_tables"]:
    run_file(os.path.join(project, "ddl", name + ".sql"))

tmp = tempfile.mkdtemp()

# ---- 3. reference data ----
copy_csv_into("country_ref", ["country_code", "currency_code", "timezone"], os.path.join(project, "data", "country_ref.csv"))
copy_csv_into("currency_rates", ["rate_date", "currency_code", "usd_per_unit"], os.path.join(project, "data", "currency_rates.csv"))

# ---- 4. clean sales (Parquet, one file per country and date) ----
files = sorted(glob.glob(os.path.join(etl_folder, "output", "clean", "country=*", "dt=*", "sales.parquet")))
frames = [pd.read_parquet(path) for path in files]
if len(frames) == 0:
    print("No clean files found in", os.path.join(etl_folder, "output", "clean"), "- run the file pipeline first.")
    sys.exit(1)
clean = pd.concat(frames, ignore_index=True)
# updated_at = the time inside run_id (run_YYYYMMDD_HHMMSS)
clean["updated_at"] = pd.to_datetime(clean["run_id"].str.replace("run_", "", regex=False), format="%Y%m%d_%H%M%S")
clean_columns = ["order_id", "order_date", "quantity", "country_code", "store_id", "city_name",
                 "item_id", "item_type", "item_category", "item_price", "run_id", "updated_at"]
clean_path = os.path.join(tmp, "clean_sales.csv")
clean[clean_columns].to_csv(clean_path, index=False)
copy_csv_into("clean_sales", clean_columns, clean_path)


# ---- 5. the raw source files ----
def to_number(text):
    try:
        return float(text)
    except (TypeError, ValueError):
        return None


source_rows = []
data_folder = os.path.join(etl_folder, "data")
for path in sorted(glob.glob(os.path.join(data_folder, "sales_orders_*.csv"))):
    name = os.path.basename(path)
    with open(path, newline="") as f:
        reader = csv.reader(f)
        next(reader, None)
        for row in reader:
            if len(row) != len(sales_columns):
                continue                     # a broken line cannot be placed in a country or date
            r = dict(zip(sales_columns, row))
            source_rows.append([name, r["order_id"], r["order_date"], r["quantity"], r["country_code"],
                                r["store_id"], r["item_id"], r["item_price"]])
for path in sorted(glob.glob(os.path.join(data_folder, "sales_orders_*.json"))):
    name = os.path.basename(path)
    with open(path) as f:
        orders = json.load(f)
    for order in orders:
        if not isinstance(order, dict):
            continue
        items = order.get("item")
        if isinstance(items, dict):
            items = [items]
        for item in items or []:
            if not isinstance(item, dict):
                continue
            source_rows.append([name, order.get("order_id"), order.get("order_date"), order.get("quantity"),
                                order.get("country_code"), order.get("store_id"),
                                item.get("item_id"), item.get("item_price")])

source_columns = ["source_file", "order_id", "order_date_raw", "quantity", "country_code", "store_id", "item_id", "item_price"]
source = pd.DataFrame(source_rows, columns=source_columns)
source["country_code"] = source["country_code"].astype("string").str.strip().str.upper()
source["order_date_raw"] = source["order_date_raw"].astype("string").str.strip()
source["quantity"] = source["quantity"].map(to_number)
source["item_price"] = source["item_price"].map(to_number)
source_path = os.path.join(tmp, "src_file_orders.csv")
source.to_csv(source_path, index=False)
copy_csv_into("src_file_orders", source_columns, source_path)

# ---- 6. the API tables, copied from the API database ----
api_tables = {
    "orders": ["order_id", "customer_id", "order_date", "quantity", "country_code", "store_id", "item_id",
               "item_price", "status", "updated_at", "channel", "run_id", "loaded_at"],
    "customers": ["customer_id", "customer_name", "email", "phone", "country_code", "city_name",
                  "signup_date", "updated_at", "run_id", "loaded_at"],
    "stg_api_rejects": ["id", "source", "raw_json", "error_message", "run_id", "rejected_at"],
}
for table, columns in api_tables.items():
    psql(TARGET_DB, "-c", "TRUNCATE " + table)
    columns_text = ", ".join(columns)
    reader = subprocess.Popen(["psql", "-X", "-q", "-d", API_DB, "-c",
                               "\\copy (SELECT " + columns_text + " FROM " + table + ") TO STDOUT WITH CSV"],
                              stdout=subprocess.PIPE)
    writer = subprocess.run(["psql", "-X", "-q", "-v", "ON_ERROR_STOP=1", "-d", TARGET_DB, "-c",
                             "\\copy " + table + " (" + columns_text + ") FROM STDIN WITH CSV"],
                            stdin=reader.stdout, capture_output=True, text=True)
    reader.stdout.close()
    reader.wait()
    if reader.returncode != 0 or writer.returncode != 0:
        print("Could not copy", table, "from", API_DB, "-", writer.stderr)
        sys.exit(1)

# ---- views (they need the tables above) ----
for name in ["v_daily_rates", "v_sales_usd", "vw_daily_sales_kpi", "vw_top_products", "vw_reconciliation", "vw_reconciliation_mismatches"]:
    run_file(os.path.join(project, "views", name + ".sql"))

print("")
print("Database", TARGET_DB, "is ready. Rows loaded:")
for table in ["country_ref", "currency_rates", "clean_sales", "src_file_orders", "orders", "customers", "stg_api_rejects"]:
    print("  ", table.ljust(16), count(table))
print("Loaded at", datetime.now().strftime("%Y-%m-%d %H:%M:%S"))
