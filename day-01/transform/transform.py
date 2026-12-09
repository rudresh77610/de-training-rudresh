# Transformation layer
# Reads the valid rows, cleans them, converts the types, adds city_name from the
# store master and writes one Parquet file per country and date:
#   output/clean/country=<code>/dt=<date>/sales.parquet
# python3 transform/transform.py     

import hashlib
import json
import os
import pandas as pd
import yaml
from datetime import datetime

# ---- Folders and config ----
transform_folder = os.path.dirname(os.path.abspath(__file__))
day_folder = os.path.join(transform_folder, "..")    # the project folder

with open(os.path.join(day_folder, "config.yaml")) as f:
    config = yaml.safe_load(f)

ingested_folder = os.path.join(day_folder, config["ingested_folder"])
validated_folder = os.path.join(day_folder, config["validated_folder"])
output_folder = os.path.join(day_folder, config["transformed_folder"])
clean_folder = os.path.join(day_folder, config["clean_folder"])
rejected_folder = os.path.join(day_folder, config["transform_rejected_folder"])
logs_folder = os.path.join(transform_folder, "logs")
os.makedirs(output_folder, exist_ok=True)
os.makedirs(clean_folder, exist_ok=True)
os.makedirs(rejected_folder, exist_ok=True)
os.makedirs(logs_folder, exist_ok=True)

# ---- Columns ----
sales_columns = ["order_id", "order_date", "quantity", "country_code", "store_id",
                 "item_id", "item_type", "item_category", "item_price"]
# the columns of the Parquet file (city_name is added from the store master)
output_columns = ["order_id", "order_date", "quantity", "country_code", "store_id", "city_name",
                  "item_id", "item_type", "item_category", "item_price",
                  "ingest_run_id", "validate_run_id", "run_id"]
rejected_columns = ["source_file", "reject_reason"] + sales_columns + [
    "ingest_run_id", "validate_run_id", "run_id"]

# ---- Log file: one file per day ----
log_path = os.path.join(logs_folder, "transform_log_" + datetime.now().strftime("%Y%m%d") + ".txt")


def write_log(message):
    with open(log_path, "a") as f:
        f.write(datetime.now().strftime("%H:%M:%S") + "  " + message + "\n")


# ---- Checkpoint: which validated files are already transformed ----
checkpoint_path = os.path.join(transform_folder, "checkpoint.json")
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
    # the valid file AND the store master, because a store master change changes city_name
    code = hashlib.md5()
    for path in [sales_path, store_path]:
        with open(path, "rb") as f:
            code.update(f.read())
    return code.hexdigest()


def clean_files_exist(date, countries):
    # are all the country files that were saved for this date still there?
    # (an old checkpoint has no list of countries, so the date is transformed again)
    if countries is None:
        return False
    for country in countries:
        if not os.path.exists(os.path.join(clean_folder, "country=" + country, "dt=" + date, "sales.parquet")):
            return False
    return True


# ---- Clean: trim spaces, empty text becomes missing ----
def trim_text(table):
    for column in table.columns:
        table[column] = table[column].str.strip()
        table.loc[table[column] == "", column] = None
    return table


# ---- Rows that could not be converted: one common file for all dates ----
def save_rejected_rows(file_name, new_rejected):
    rejected_path = os.path.join(rejected_folder, config["transform_rejected_file"])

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
files_done = 0
files_skipped = 0
total_written = 0
total_rejected = 0
current_work = "starting up"
write_log("==== " + run_id + " | Run started ====")

try:
    import pyarrow    # Parquet needs it. If it is missing, the run stops here with a clear message.

    store_path = os.path.join(ingested_folder, "store_master.csv")

    # ---- Store master: clean it and save it too ----
    current_work = "cleaning the store master"
    with open(store_path, "rb") as f:
        store_fingerprint = hashlib.md5(f.read()).hexdigest()
    store_output_path = os.path.join(output_folder, "store_master_clean.parquet")

    saved = checkpoint["files"].get("store_master.csv")
    if saved is not None and saved["fingerprint"] == store_fingerprint and os.path.exists(store_output_path):
        print("Skipped (already done): store_master.csv")
        write_log("Skipped (already done): store_master.csv")
    else:
        store_table = pd.read_csv(store_path, dtype=str)
        store_table = store_table.rename(columns={"run_id": "ingest_run_id"})
        store_table = trim_text(store_table)
        store_table["country_code"] = store_table["country_code"].str.upper()
        store_table["run_id"] = run_id
        store_table = store_table[["store_id", "country_code", "city_name", "ingest_run_id", "run_id"]]

        # the same store_id + country_code twice: keep the last row
        store_rows_before = len(store_table)
        store_table = store_table.drop_duplicates(["store_id", "country_code"], keep="last")
        store_duplicates = store_rows_before - len(store_table)

        store_temp_path = store_output_path + ".tmp"
        store_table.to_parquet(store_temp_path, index=False)
        os.replace(store_temp_path, store_output_path)

        checkpoint["files"]["store_master.csv"] = {"fingerprint": store_fingerprint, "status": "done"}
        save_checkpoint()
        print("Transformed: store_master.csv | rows written:", len(store_table))
        write_log("Done: store_master.csv -> store_master_clean.parquet | rows written: "
                  + str(len(store_table)) + " | duplicate stores removed: " + str(store_duplicates))

    sales_files = []
    for file_name in sorted(os.listdir(validated_folder)):
        if file_name.startswith("sales_orders_") and file_name.endswith(".csv"):
            sales_files.append(file_name)

    for file_name in sales_files:
        current_work = "checking " + file_name
        sales_path = os.path.join(validated_folder, file_name)
        fingerprint = get_fingerprint(sales_path, store_path)

        # skip if this file was transformed before and nothing changed
        saved = checkpoint["files"].get(file_name)
        file_date = file_name.replace("sales_orders_", "").replace(".csv", "")
        if (saved is not None and saved["fingerprint"] == fingerprint and saved["status"] == "done"
                and clean_files_exist(file_date, saved.get("countries"))):
            print("Skipped (already done):", file_name)
            write_log("Skipped (already done): " + file_name)
            files_skipped = files_skipped + 1
            continue

        # ---- 1. Read and clean ----
        current_work = "cleaning " + file_name
        sales = pd.read_csv(sales_path, dtype=str)
        sales = sales.rename(columns={"run_id": "validate_run_id"})
        sales = trim_text(sales)
        sales["country_code"] = sales["country_code"].str.upper()

        # ---- 2. Convert the types (a value that cannot be converted is rejected) ----
        current_work = "converting the types of " + file_name
        order_date = pd.to_datetime(sales["order_date"], format="%Y-%m-%d", errors="coerce")
        quantity = pd.to_numeric(sales["quantity"], errors="coerce")
        price = pd.to_numeric(sales["item_price"], errors="coerce")

        sales["reject_reason"] = ""
        sales.loc[sales["order_date"].notna() & order_date.isna(),
                  "reject_reason"] += "order_date is not a valid date; "
        sales.loc[sales["quantity"].notna() & (quantity.isna() | (quantity != quantity.round())),
                  "reject_reason"] += "quantity is not a whole number; "
        sales.loc[sales["item_price"].notna() & price.isna(),
                  "reject_reason"] += "item_price is not a number; "
        sales["reject_reason"] = sales["reject_reason"].str.rstrip("; ")

        is_bad = sales["reject_reason"] != ""
        rejected = sales[is_bad].copy()
        rejected["source_file"] = file_name
        rejected["run_id"] = run_id

        good = sales[~is_bad].copy()
        good["order_date"] = order_date[~is_bad].dt.date
        good["quantity"] = quantity[~is_bad].astype("int64")
        good["item_price"] = price[~is_bad]

        # ---- 3. Add city_name from the store master ----
        current_work = "adding city_name to " + file_name
        stores = pd.read_csv(store_path, dtype=str)
        stores = trim_text(stores)
        stores["country_code"] = stores["country_code"].str.upper()
        stores = stores[["store_id", "country_code", "city_name"]]

        stores_before = len(stores)
        # same store_id AND country_code twice: keep the last row (so no order row is doubled)
        stores = stores.drop_duplicates(["store_id", "country_code"], keep="last")
        duplicate_stores = stores_before - len(stores)

        rows_before = len(good)
        good = good.merge(stores, on=["store_id", "country_code"], how="left")
        if len(good) != rows_before:
            raise Exception("The join changed the number of rows: " + str(rows_before) + " -> " + str(len(good)))
        no_city = int(good["city_name"].isna().sum())

        # ---- 4. Save: Parquet for the clean rows, a CSV for the rows that could not be converted ----
        current_work = "saving the results of " + file_name
        date = file_name.replace("sales_orders_", "").replace(".csv", "")
        good["run_id"] = run_id

        # one file per country: output/clean/country=<code>/dt=<date>/sales.parquet
        # first every file is written as .tmp, then all of them are renamed
        temp_files = []
        rows_per_country = {}
        for country in sorted(good["country_code"].dropna().unique()):
            country_rows = good[good["country_code"] == country]
            date_folder = os.path.join(clean_folder, "country=" + country, "dt=" + date)
            os.makedirs(date_folder, exist_ok=True)
            final_path = os.path.join(date_folder, "sales.parquet")
            temp_path = final_path + ".tmp"
            country_rows[output_columns].to_parquet(temp_path, index=False)
            temp_files.append([temp_path, final_path])
            rows_per_country[country] = len(country_rows)

        if sum(rows_per_country.values()) != len(good):
            raise Exception("Some rows have no country_code, so they cannot be saved in a country folder")

        for pair in temp_files:
            os.replace(pair[0], pair[1])    # the old file stays safe until the new one is complete

        # a country with no rows for this date any more: remove its old file for this date
        for country_folder in os.listdir(clean_folder):
            if not country_folder.startswith("country="):
                continue
            country = country_folder.replace("country=", "")
            old_date_folder = os.path.join(clean_folder, country_folder, "dt=" + date)
            if country not in rows_per_country and os.path.exists(old_date_folder):
                for old_name in os.listdir(old_date_folder):
                    os.remove(os.path.join(old_date_folder, old_name))
                os.rmdir(old_date_folder)
                if len(os.listdir(os.path.join(clean_folder, country_folder))) == 0:
                    os.rmdir(os.path.join(clean_folder, country_folder))    # the country has no dates left

        country_text = ", ".join([c + ": " + str(rows_per_country[c]) for c in rows_per_country])

        save_rejected_rows(file_name, rejected[rejected_columns])

        # checkpoint: mark done only after everything is saved
        checkpoint["files"][file_name] = {"fingerprint": fingerprint, "status": "done",
                                          "countries": list(rows_per_country)}
        save_checkpoint()

        files_done = files_done + 1
        total_written = total_written + len(good)
        total_rejected = total_rejected + len(rejected)
        print("Transformed:", file_name, "| rows written:", len(good), "| rows rejected:", len(rejected))
        write_log("Done: " + file_name + " -> clean/country=*/dt=" + date + " (" + country_text + ")"
                  + " | rows written: " + str(len(good))
                  + " | rows rejected: " + str(len(rejected))
                  + " | rows without a city: " + str(no_city)
                  + " | duplicate stores removed: " + str(duplicate_stores))

    seconds = round((datetime.now() - run_started).total_seconds())
    write_log("==== " + run_id + " | Run finished OK | files transformed: " + str(files_done)
              + " | files skipped: " + str(files_skipped)
              + " | rows written: " + str(total_written)
              + " | rows rejected: " + str(total_rejected)
              + " | time taken: " + str(seconds) + " sec ====")
    print("Finished. Log file:", log_path)

except (Exception, KeyboardInterrupt) as error:
    write_log("==== " + run_id + " | Run STOPPED while working on: " + current_work + " ====")
    write_log("Problem: " + type(error).__name__ + ": " + str(error))
    write_log("Rows written so far: " + str(total_written) + " | rows rejected so far: " + str(total_rejected))
    write_log("Run again to continue.")
    raise
