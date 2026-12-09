# Validation layer
# Reads the ingested sales files and checks every row with SQL (SQLite).
# Valid rows go to validated_data/, rejected rows go to one common file.

import hashlib
import json
import os
import sqlite3
import pandas as pd
import yaml
from datetime import datetime

# ---- Folders and config ----
validate_folder = os.path.dirname(os.path.abspath(__file__))
day_folder = os.path.join(validate_folder, "..")

with open(os.path.join(day_folder, "config.yaml")) as f:
    config = yaml.safe_load(f)

ingested_folder = os.path.join(day_folder, config["ingested_folder"])
validated_folder = os.path.join(day_folder, config["validated_folder"])
rejected_folder = os.path.join(day_folder, config["rejected_folder"])
logs_folder = os.path.join(validate_folder, "logs")
os.makedirs(validated_folder, exist_ok=True)
os.makedirs(rejected_folder, exist_ok=True)
os.makedirs(logs_folder, exist_ok=True)

# ---- Columns of the files we write ----
sales_columns = [
    "order_id",
    "order_date",
    "quantity",
    "country_code",
    "store_id",
    "item_id",
    "item_type",
    "item_category",
    "item_price",
]
# ingest_run_id = the run that made the ingested file, run_id = this run
valid_columns = sales_columns + ["ingest_run_id", "run_id"]
rejected_columns = ["source_file", "reject_reason"] + valid_columns

# ---- The SQL: one reason text for each rule, joined for every row ----
country_list = "'" + "','".join(config["valid_country_codes"]) + "'"

check_sql = """
SELECT s.*,
  rtrim(
    CASE WHEN s.order_id IS NULL THEN 'order_id is null; ' ELSE '' END ||
    CASE WHEN s.order_date IS NULL THEN 'order_date is null; ' ELSE '' END ||
    CASE WHEN s.store_id IS NULL THEN 'store_id is null; ' ELSE '' END ||
    CASE WHEN COALESCE(CAST(s.quantity AS REAL), 0) <= 0 THEN 'quantity not above 0; ' ELSE '' END ||
    CASE WHEN s.country_code IS NULL OR s.country_code NOT IN (""" + country_list + """)
         THEN 'invalid country_code; ' ELSE '' END ||
    CASE WHEN s.store_id IS NOT NULL AND s.store_id NOT IN (SELECT store_id FROM stores)
         THEN 'store_id not in store master; ' ELSE '' END ||
    CASE WHEN s.order_date > ? THEN 'order_date in the future; ' ELSE '' END
  , '; ') AS reject_reason
FROM sales s
"""

# ---- Log file: one file per day ----
log_path = os.path.join(logs_folder, "validate_log_" + datetime.now().strftime("%Y%m%d") + ".txt")


def write_log(message):
    with open(log_path, "a") as f:
        f.write(datetime.now().strftime("%H:%M:%S") + "  " + message + "\n")


# ---- Checkpoint: which ingested files are already validated ----
checkpoint_path = os.path.join(validate_folder, "checkpoint.json")
if os.path.exists(checkpoint_path):
    with open(checkpoint_path) as f:
        checkpoint = json.load(f)
else:
    checkpoint = {"files": {}}


def save_checkpoint():
    temp_path = checkpoint_path + ".tmp"
    with open(temp_path, "w") as f:
        json.dump(checkpoint, f, indent=2)
    os.replace(temp_path, checkpoint_path)


def get_fingerprint(sales_path, store_path):
    # the sales file AND the store master, because a store master change can change the result
    code = hashlib.md5()
    for path in [sales_path, store_path]:
        with open(path, "rb") as f:
            code.update(f.read())
    return code.hexdigest()


# ---- Rejected rows: one common file for all dates ----
def save_rejected_rows(file_name, new_rejected):
    rejected_path = os.path.join(rejected_folder, config["rejected_file"])

    old_rows = []
    if os.path.exists(rejected_path):
        old = pd.read_csv(rejected_path, dtype=str, keep_default_na=False)
        for row in old.to_dict("records"):
            if row["source_file"] != file_name:    # keep the other dates
                old_rows.append(row)

    all_rows = old_rows + new_rejected.to_dict("records")
    pd.DataFrame(all_rows, columns=rejected_columns).to_csv(rejected_path, index=False)


# =====================================================================
# Run
# =====================================================================
run_started = datetime.now()
run_id = "run_" + run_started.strftime("%Y%m%d_%H%M%S")
today = run_started.strftime("%Y-%m-%d")
files_validated = 0
files_skipped = 0
total_valid = 0
total_rejected = 0
current_work = "starting up"
write_log("==== " + run_id + " | Run started ====")

try:
    store_path = os.path.join(ingested_folder, "store_master.csv")

    sales_files = []
    for file_name in sorted(os.listdir(ingested_folder)):
        if file_name.startswith("sales_orders_") and file_name.endswith(".csv"):
            sales_files.append(file_name)

    for file_name in sales_files:
        current_work = "checking " + file_name
        sales_path = os.path.join(ingested_folder, file_name)
        fingerprint = get_fingerprint(sales_path, store_path)

        # skip if this file was validated before and nothing changed
        saved = checkpoint["files"].get(file_name)
        if saved is not None and saved["fingerprint"] == fingerprint and saved["status"] == "done":
            print("Skipped (already done):", file_name)
            write_log("Skipped (already done): " + file_name)
            files_skipped = files_skipped + 1
            continue

        # load the sales and the stores into SQLite
        current_work = "running the SQL checks on " + file_name
        sales = pd.read_csv(sales_path, dtype=str)
        sales = sales.rename(columns={"run_id": "ingest_run_id"})
        stores = pd.read_csv(store_path, dtype=str)

        conn = sqlite3.connect(":memory:")
        sales.to_sql("sales", conn, index=False)
        stores.to_sql("stores", conn, index=False)
        checked = pd.read_sql(check_sql, conn, params=[today])
        conn.close()

        # split into valid and rejected rows
        checked["run_id"] = run_id
        valid = checked[checked["reject_reason"] == ""]
        rejected = checked[checked["reject_reason"] != ""].copy()
        rejected["source_file"] = file_name

        # save (same file name = replaced, so a re-run makes no duplicates)
        current_work = "saving the results of " + file_name
        valid[valid_columns].to_csv(os.path.join(validated_folder, file_name), index=False)
        save_rejected_rows(file_name, rejected[rejected_columns])

        # checkpoint: mark done only after everything is saved
        checkpoint["files"][file_name] = {"fingerprint": fingerprint, "status": "done"}
        save_checkpoint()

        files_validated = files_validated + 1
        total_valid = total_valid + len(valid)
        total_rejected = total_rejected + len(rejected)
        print("Validated:", file_name, "| valid rows:", len(valid), "| rejected rows:", len(rejected))
        write_log("Done: " + file_name + " | valid rows: " + str(len(valid))
                  + " | rejected rows: " + str(len(rejected)))

    seconds = round((datetime.now() - run_started).total_seconds())
    write_log("==== " + run_id + " | Run finished OK | files validated: " + str(files_validated)
              + " | files skipped: " + str(files_skipped)
              + " | valid rows: " + str(total_valid)
              + " | rejected rows: " + str(total_rejected)
              + " | time taken: " + str(seconds) + " sec ====")
    print("Finished. Log file:", log_path)

except (Exception, KeyboardInterrupt) as error:
    write_log("==== " + run_id + " | Run STOPPED while working on: " + current_work + " ====")
    write_log("Problem: " + type(error).__name__ + ": " + str(error))
    write_log("Valid rows so far: " + str(total_valid) + " | rejected rows so far: " + str(total_rejected))
    write_log("Run again to continue.")
    raise
