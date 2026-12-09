# Analytics layer (star schema)
# Builds 4 tables from the clean files (output/clean/country=<code>/dt=<date>/sales.parquet):
#   dim_store   - one row per store version (history is kept)
#   dim_item    - one row per item (latest price)
#   dim_order   - one row per order
#   fact_sales  - one row per sale, with the details of all three dimensions
# Incremental: only dates after the watermark are loaded.
# Needs pyarrow:  pip3 install pyarrow

import hashlib
import json
import os
import pandas as pd
import yaml
from datetime import datetime

# ---- Folders and config ----
analytics_folder = os.path.dirname(os.path.abspath(__file__))
day_folder = os.path.join(analytics_folder, "..")    # the "Day 1" folder

with open(os.path.join(day_folder, "config.yaml")) as f:
    config = yaml.safe_load(f)

transformed_folder = os.path.join(day_folder, config["transformed_folder"])    # store_master_clean.parquet
clean_folder = os.path.join(day_folder, config["clean_folder"])                # the clean sales files
output_folder = os.path.join(day_folder, config["analytics_folder"])
logs_folder = os.path.join(analytics_folder, "logs")
os.makedirs(output_folder, exist_ok=True)
os.makedirs(logs_folder, exist_ok=True)

# ---- Table files and columns ----
dim_store_path = os.path.join(output_folder, "dim_store.parquet")
dim_item_path = os.path.join(output_folder, "dim_item.parquet")
dim_order_path = os.path.join(output_folder, "dim_order.parquet")
fact_sales_path = os.path.join(output_folder, "fact_sales.parquet")

dim_store_columns = ["store_id", "country_code", "city_name", "valid_from", "valid_to", "is_current", "run_id"]
dim_item_columns = ["item_id", "item_type", "item_category", "item_price", "run_id"]
dim_order_columns = ["order_id", "order_date", "store_id", "country_code", "source_file", "run_id"]
fact_sales_columns = ["order_id", "order_date", "store_id", "country_code", "city_name",
                      "item_id", "item_type", "item_category", "item_price",
                      "quantity", "total_amount", "source_file", "run_id"]

FIRST_DATE = "1900-01-01"    # valid_from of the stores loaded the very first time
LAST_DATE = "9999-12-31"     # valid_to of a store row that is still current


log_path = os.path.join(logs_folder, "analytics_log_" + datetime.now().strftime("%Y%m%d") + ".txt")


def write_log(message):
    with open(log_path, "a") as f:
        f.write(datetime.now().strftime("%H:%M:%S") + "  " + message + "\n")


# ---- Checkpoint: the watermark and the fingerprints ----
checkpoint_path = os.path.join(analytics_folder, "checkpoint.json")
if os.path.exists(checkpoint_path):
    with open(checkpoint_path) as f:
        checkpoint = json.load(f)
else:
    checkpoint = {"watermark": "", "store_master": "", "files": {}}


def save_checkpoint():
    temp_path = checkpoint_path + ".tmp"
    with open(temp_path, "w") as f:
        json.dump(checkpoint, f, indent=2)
    os.replace(temp_path, checkpoint_path)


def get_fingerprint(path):
    with open(path, "rb") as f:
        return hashlib.md5(f.read()).hexdigest()


def get_date_fingerprint(paths):
    # one fingerprint for all the country files of one date
    code = hashlib.md5()
    for path in sorted(paths):
        code.update(os.path.relpath(path, clean_folder).encode())    # the country and date folder names
        with open(path, "rb") as f:
            code.update(f.read())
    return code.hexdigest()


def find_clean_files():
    # {"20261204": [".../country=AE/dt=20261204/sales.parquet", ".../country=IN/dt=20261204/sales.parquet"], ...}
    found = {}
    if not os.path.exists(clean_folder):
        return found
    for country_folder in sorted(os.listdir(clean_folder)):
        if not country_folder.startswith("country="):
            continue
        for date_folder in sorted(os.listdir(os.path.join(clean_folder, country_folder))):
            if not date_folder.startswith("dt="):
                continue
            path = os.path.join(clean_folder, country_folder, date_folder, "sales.parquet")
            if os.path.exists(path):
                file_date = date_folder.replace("dt=", "")
                found.setdefault(file_date, []).append(path)
    return found


def read_table(path, columns):
    # read an existing table, or start with an empty one
    if os.path.exists(path):
        return pd.read_parquet(path)
    return pd.DataFrame(columns=columns)


def save_table(table, path):
    temp_path = path + ".tmp"
    table.to_parquet(temp_path, index=False)
    os.replace(temp_path, path)    # the old file stays safe until the new one is complete


# =====================================================================
# Run
# =====================================================================
run_started = datetime.now()
run_id = "run_" + run_started.strftime("%Y%m%d_%H%M%S")
today = run_started.strftime("%Y-%m-%d")
files_done = 0
files_skipped = 0
fact_rows_added = 0
current_work = "starting up"
write_log("==== " + run_id + " | Run started ====")

try:
    import pyarrow    

    # ---------------------------------------------------------------
    # 1. dim_store: add new stores, add a new row when a city changes
    # ---------------------------------------------------------------
    
    current_work = "dim_store"
    store_clean_path = os.path.join(transformed_folder, "store_master_clean.parquet")
    store_fingerprint = get_fingerprint(store_clean_path)

    if checkpoint["store_master"] == store_fingerprint and os.path.exists(dim_store_path):
        print("Skipped (already done): dim_store")
        write_log("Skipped (already done): dim_store")
        dim_store = pd.read_parquet(dim_store_path)
    else:
        dim_store = read_table(dim_store_path, dim_store_columns)
        new_stores = pd.read_parquet(store_clean_path)

        # the rows that are current now, by key
        current_rows = {}
        for index, row in dim_store.iterrows():
            if row["is_current"] == "Y":
                current_rows[row["store_id"] + "|" + row["country_code"]] = index

        rows_to_add = []
        stores_added = 0
        stores_changed = 0
        for row in new_stores.to_dict("records"):
            key = row["store_id"] + "|" + row["country_code"]
            new_row = {"store_id": row["store_id"], "country_code": row["country_code"],
                       "city_name": row["city_name"], "valid_from": today,
                       "valid_to": LAST_DATE, "is_current": "Y", "run_id": run_id}
            if key not in current_rows:
                # a new store: it has no older version, so it is valid from the start
                # (orders of earlier dates can arrive after we first see the store)
                new_row["valid_from"] = FIRST_DATE
                rows_to_add.append(new_row)           # a new store
                stores_added = stores_added + 1
            else:
                index = current_rows[key]
                if dim_store.loc[index, "city_name"] != row["city_name"]:
                    dim_store.loc[index, "valid_to"] = today      # close the old row
                    dim_store.loc[index, "is_current"] = "N"
                    rows_to_add.append(new_row)       # add the new row
                    stores_changed = stores_changed + 1

        if len(rows_to_add) > 0:
            dim_store = pd.concat([dim_store, pd.DataFrame(rows_to_add)], ignore_index=True)
        dim_store = dim_store[dim_store_columns]
        save_table(dim_store, dim_store_path)

        checkpoint["store_master"] = store_fingerprint
        save_checkpoint()
        print("dim_store | new stores:", stores_added, "| changed stores:", stores_changed)
        write_log("Done: dim_store | new stores: " + str(stores_added)
                  + " | changed stores (new row added): " + str(stores_changed)
                  + " | total rows: " + str(len(dim_store)))

    # ---------------------------------------------------------------
    # 2. The sales files: only new dates, or a date whose file changed
    # ---------------------------------------------------------------
    dim_item = read_table(dim_item_path, dim_item_columns)
    dim_order = read_table(dim_order_path, dim_order_columns)
    fact_sales = read_table(fact_sales_path, fact_sales_columns)
    watermark = checkpoint["watermark"]
    new_fingerprints = {}

    clean_files = find_clean_files()

    for file_date in sorted(clean_files):
        # file_name is the name of this date in the tables (source_file) and in the checkpoint
        file_name = "sales_clean_" + file_date
        current_work = "reading " + file_name
        sales_paths = clean_files[file_date]
        fingerprint = get_date_fingerprint(sales_paths)

        if file_date > watermark:
            reason = "new date"
        elif checkpoint["files"].get(file_name, {}).get("fingerprint") != fingerprint:
            reason = "old date, file changed"
        else:
            print("Skipped (already done):", file_name)
            write_log("Skipped (already done): " + file_name)
            files_skipped = files_skipped + 1
            continue

        sales = pd.concat([pd.read_parquet(path) for path in sales_paths], ignore_index=True)
        sales["order_date"] = sales["order_date"].astype(str)
        sales["source_file"] = file_name
        sales["run_id"] = run_id

        # ---- dim_item: new items are added, a changed price is overwritten ----
        current_work = "dim_item for " + file_name
        items = sales[["item_id", "item_type", "item_category", "item_price", "run_id"]]
        dim_item = pd.concat([dim_item, items], ignore_index=True)
        dim_item = dim_item.drop_duplicates("item_id", keep="last")[dim_item_columns]

        # ---- dim_order: the rows of this file replace the old rows of the same file ----
        current_work = "dim_order for " + file_name
        dim_order = dim_order[dim_order["source_file"] != file_name]
        orders = sales[dim_order_columns]
        dim_order = pd.concat([dim_order, orders], ignore_index=True)

        # ---- fact_sales: join the store version that was current on the order date ----
        current_work = "fact_sales for " + file_name
        fact = sales.drop(columns=["city_name"])
        fact = fact.merge(dim_store[["store_id", "country_code", "city_name", "valid_from", "valid_to"]],
                          on=["store_id", "country_code"], how="left")
        right_version = (fact["order_date"] >= fact["valid_from"]) & (fact["order_date"] < fact["valid_to"])
        no_store = fact["valid_from"].isna()
        fact = fact[right_version | no_store]
        if len(fact) != len(sales):
            raise Exception("The store join changed the number of rows: "
                            + str(len(sales)) + " -> " + str(len(fact)))
        fact["total_amount"] = (fact["quantity"] * fact["item_price"]).round(2)
        fact = fact[fact_sales_columns]

        fact_sales = fact_sales[fact_sales["source_file"] != file_name]
        fact_sales = pd.concat([fact_sales, fact], ignore_index=True)

        new_fingerprints[file_name] = fingerprint
        if file_date > watermark:
            watermark = file_date
        files_done = files_done + 1
        fact_rows_added = fact_rows_added + len(fact)
        print("Loaded:", file_name, "|", reason, "| rows:", len(fact))
        write_log("Done: " + file_name + " (" + reason + ") | fact rows: " + str(len(fact))
                  + " | rows without a city: " + str(int(fact["city_name"].isna().sum())))

    # ---------------------------------------------------------------
    # 3. Save everything, then move the watermark
    # ---------------------------------------------------------------
    if files_done > 0:
        current_work = "saving the tables"
        save_table(dim_item, dim_item_path)
        save_table(dim_order, dim_order_path)
        save_table(fact_sales, fact_sales_path)

        # the checkpoint moves only after all the tables are saved
        for file_name in new_fingerprints:
            checkpoint["files"][file_name] = {"fingerprint": new_fingerprints[file_name]}
        checkpoint["watermark"] = watermark
        save_checkpoint()

    seconds = round((datetime.now() - run_started).total_seconds())
    write_log("==== " + run_id + " | Run finished OK | files loaded: " + str(files_done)
              + " | files skipped: " + str(files_skipped)
              + " | fact rows added: " + str(fact_rows_added)
              + " | watermark: " + watermark
              + " | time taken: " + str(seconds) + " sec ====")
    print("Finished. Watermark:", watermark, "| Log file:", log_path)

except (Exception, KeyboardInterrupt) as error:
    write_log("==== " + run_id + " | Run STOPPED while working on: " + current_work + " ====")
    write_log("Problem: " + type(error).__name__ + ": " + str(error))
    write_log("Nothing was saved for this run. Run again to continue.")
    raise
