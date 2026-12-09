
# python3 ingest.py 

import csv
import hashlib
import json
import math
import os
import pandas as pd
import yaml
from datetime import datetime

CHUNK_SIZE = 100    # rows in one chunk

# ---- Folders and config ----
ingest_folder = os.path.dirname(os.path.abspath(__file__))
day_folder = os.path.join(ingest_folder, "..")

with open(os.path.join(day_folder, "config.yaml")) as f:
    config = yaml.safe_load(f)

data_folder = os.path.join(day_folder, config["data_folder"])
ingested_folder = os.path.join(day_folder, config["ingested_folder"])
bad_rows_folder = os.path.join(day_folder, config["bad_rows_folder"])
chunks_folder = os.path.join(ingest_folder, "chunks")
os.makedirs(ingested_folder, exist_ok=True)
os.makedirs(bad_rows_folder, exist_ok=True)
os.makedirs(chunks_folder, exist_ok=True)

# ---- Schema (expected columns) ----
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

schema = {
    "csv": sales_columns,
    "json": sales_columns,
    "excel": ["store_id", "country_code", "city_name"],
    "output_sales": sales_columns + ["run_id"],
    "output_excel": ["store_id", "country_code", "city_name", "run_id"],
}


def make_bad_row(source_file, location, reason, raw_data):
    return {
        "source_file": source_file,
        "location": location,
        "reason": reason,
        "raw_data": raw_data,
    }


# Step 1: load all records of a file (nothing is checked yet)

def load_csv_records(path, file_name):
    records = []
    with open(path, newline="") as f:
        reader = csv.reader(f)
        header = next(reader)
        if header != schema["csv"]:
            raise Exception("Header of " + file_name + " does not match the schema")
        for row in reader:
            if row != []:   
                records.append((reader.line_num, row))
    return records


def load_json_records(path, file_name):
    with open(path) as f:
        orders = json.load(f)
    records = []
    number = 0
    for order in orders:
        number = number + 1
        records.append((number, order))
    return records


def load_excel_records(path, file_name):
    df = pd.read_excel(path, dtype=str)
    for c in schema["excel"]:
        if c not in df.columns:
            raise Exception("Column " + c + " is missing in " + file_name)
    records = []
    for index, row in df.iterrows():
        records.append((index + 2, row.to_dict()))   
    return records


# Step 2: check one chunk -> good rows and bad rows


def check_csv_chunk(file_name, chunk):
    columns = schema["csv"]
    good_rows = []
    bad_rows = []
    for line_number, row in chunk:
        if len(row) != len(columns):
            bad_rows.append(make_bad_row(file_name, "line " + str(line_number),
                                         "wrong number of values", ",".join(row)))
        else:
            good_rows.append(row)
    return good_rows, bad_rows


def check_json_chunk(file_name, chunk):
    columns = schema["json"]
    good_rows = []
    bad_rows = []
    for number, order in chunk:
        location = "record " + str(number)
        raw = json.dumps(order)

        if not isinstance(order, dict):
            bad_rows.append(make_bad_row(file_name, location, "record is not an object", raw))
            continue

        items = order.get("item")
        if not items:    # missing, null, {} or []
            bad_rows.append(make_bad_row(file_name, location, "empty item", raw))
            continue
        if isinstance(items, dict):
            items = [items]    # one item becomes a list of one

        problem = None
        new_rows = []
        for item in items:
            if not isinstance(item, dict):
                problem = "item is not an object"
                break
            # order fields + item fields in one flat row
            row = dict(order)
            row.pop("item")
            row.update(item)

            missing = [c for c in columns if c not in row]
            extra = [k for k in row if k not in columns]
            if missing:
                problem = "missing field: " + ", ".join(missing)
                break
            if extra:
                problem = "unexpected field: " + ", ".join(extra)
                break
            new_rows.append([row[c] for c in columns])

        if problem:
            bad_rows.append(make_bad_row(file_name, location, problem, raw))
        else:
            good_rows.extend(new_rows)
    return good_rows, bad_rows


def check_excel_chunk(file_name, chunk):
    columns = schema["excel"]
    good_rows = []
    bad_rows = []
    for row_number, row in chunk:
        has_extra_value = False
        for c in row:
            if c not in columns and pd.notna(row[c]):
                has_extra_value = True
        if has_extra_value:
            raw = ",".join("" if pd.isna(v) else str(v) for v in row.values())
            bad_rows.append(make_bad_row(file_name, "row " + str(row_number),
                                         "value outside the schema columns", raw))
        else:
            good_rows.append([None if pd.isna(row[c]) else row[c] for c in columns])
    return good_rows, bad_rows


def load_records(path, file_name, extension):
    if extension == ".csv":
        return load_csv_records(path, file_name)
    if extension == ".json":
        return load_json_records(path, file_name)
    return load_excel_records(path, file_name)


def check_chunk(file_name, extension, chunk):
    if extension == ".csv":
        return check_csv_chunk(file_name, chunk)
    if extension == ".json":
        return check_json_chunk(file_name, chunk)
    return check_excel_chunk(file_name, chunk)



checkpoint_path = os.path.join(ingest_folder, "checkpoint.json")
if os.path.exists(checkpoint_path):
    with open(checkpoint_path) as f:
        checkpoint = json.load(f)
else:
    # watermark = the latest date that was loaded
    checkpoint = {"watermark": "", "files": {}}


def save_checkpoint():
    temp_path = checkpoint_path + ".tmp"
    with open(temp_path, "w") as f:
        json.dump(checkpoint, f, indent=2)
    os.replace(temp_path, checkpoint_path)    # old file stays safe until the new one is complete


def get_fingerprint(path):
    with open(path, "rb") as f:
        return hashlib.md5(f.read()).hexdigest()


def chunk_path(file_name, chunk_number):
    folder = os.path.join(chunks_folder, file_name)
    os.makedirs(folder, exist_ok=True)
    return os.path.join(folder, "chunk_" + str(chunk_number).zfill(4) + ".json")


def file_state(file_name, fingerprint):
    saved = checkpoint["files"].get(file_name)
    if saved is None or "total_chunks" not in saved or saved["fingerprint"] != fingerprint:
        return "fresh"      # new file, changed file, or old checkpoint format
    if saved["status"] == "done":
        return "done"
    return "resume"         # stopped in the middle last time


# Bad rows: one common file for all dates

def save_bad_rows(group_files, new_bad_rows):
    bad_path = os.path.join(bad_rows_folder, config["bad_rows_file"])
    bad_columns = ["source_file", "location", "reason", "raw_data", "run_id"]

    old_rows = []
    if os.path.exists(bad_path):
        old = pd.read_csv(bad_path, dtype=str, keep_default_na=False)
        for row in old.to_dict("records"):
            if row["source_file"] not in group_files:    # keep other dates
                old_rows.append(row)

    for row in new_bad_rows:
        row["run_id"] = run_id

    all_rows = old_rows + new_bad_rows
    pd.DataFrame(all_rows, columns=bad_columns).to_csv(bad_path, index=False)
    print("  Bad rows found:", len(new_bad_rows), "| bad rows in common file:", len(all_rows))


# ---- Log file: one file per day, every run adds its lines to it ----

logs_folder = os.path.join(ingest_folder, "logs")
os.makedirs(logs_folder, exist_ok=True)
log_path = os.path.join(logs_folder, "ingest_log_" + datetime.now().strftime("%Y%m%d") + ".txt")


def write_log(message):
    with open(log_path, "a") as f:
        f.write(datetime.now().strftime("%H:%M:%S") + "  " + message + "\n")


# ---- Run: counters for the log ----
run_started = datetime.now()
run_id = "run_" + run_started.strftime("%Y%m%d_%H%M%S")    # e.g. run_20261203_184100
groups_processed = 0
groups_skipped = 0
total_good_rows = 0
total_bad_rows = 0
current_work = "starting up"
write_log("==== Run started ====")

try:   
# Group the files: sales files by date, store master alone
    groups = {}    # group name -> list of file names
    for file_name in sorted(os.listdir(data_folder)):
        name, extension = os.path.splitext(file_name)
        extension = extension.lower()
        if extension == ".csv" or extension == ".json":
            group = name.split("_")[-1]    
        elif extension == ".xlsx":
            group = name  
        else:
            continue
        if group not in groups:
            groups[group] = []
        groups[group].append(file_name)

    # Process each group

    for group in sorted(groups):
        files = groups[group]
        current_work = "group " + group
        is_sales = group.isdigit()

        fingerprints = {}
        states = {}
        is_new = False
        for file_name in files:
            fingerprints[file_name] = get_fingerprint(os.path.join(data_folder, file_name))
            states[file_name] = file_state(file_name, fingerprints[file_name])
            if file_name not in checkpoint["files"]:
                is_new = True

        # skip the group if every file is done and its content has not changed
        if all(states[file_name] == "done" for file_name in files):
            print("Skipped (already done):", ", ".join(files))
            write_log("Skipped (already done): " + ", ".join(files))
            groups_skipped = groups_skipped + 1
            continue

        if is_new:
            message = "New files: " + ", ".join(files)
            print(message)
            write_log(message)
        elif "resume" in states.values():
            message = "Resuming the files that stopped last time: " + ", ".join(files)
            print(message)
            write_log(message)
        else:
            message = "Files changed, running again: " + ", ".join(files)
            print(message)
            write_log(message)

        watermark = checkpoint["watermark"]
        if is_sales and is_new and watermark != "" and group < watermark:
            print("  Warning: late data. Date", group, "is older than the watermark", watermark)
            write_log("Warning: late data. Date " + group + " is older than the watermark " + watermark)

        # ---- load chunk by chunk, checkpoint after every chunk ----
        for file_name in files:
            if states[file_name] == "done":
                continue

            path = os.path.join(data_folder, file_name)
            extension = os.path.splitext(file_name)[1].lower()
            current_work = "reading " + file_name
            records = load_records(path, file_name, extension)
            total_chunks = math.ceil(len(records) / CHUNK_SIZE)

            if states[file_name] == "fresh":
                checkpoint["files"][file_name] = {
                    "fingerprint": fingerprints[file_name],
                    "status": "in_progress",
                    "chunks_done": 0,
                    "total_chunks": total_chunks,
                }
                save_checkpoint()

            entry = checkpoint["files"][file_name]
            first_chunk = entry["chunks_done"] + 1
            print("  ", file_name, "| records:", len(records), "| chunks:", total_chunks,
                  "| starting at chunk", first_chunk)

            for chunk_number in range(first_chunk, total_chunks + 1):
                current_work = file_name + ", chunk " + str(chunk_number) + " of " + str(total_chunks)
                start = (chunk_number - 1) * CHUNK_SIZE
                chunk = records[start:start + CHUNK_SIZE]
                good_rows, bad_rows = check_chunk(file_name, extension, chunk)

                # save this chunk (same chunk number = same file, so no duplicates)

                with open(chunk_path(file_name, chunk_number), "w") as f:
                    json.dump({"good": good_rows, "bad": bad_rows}, f)

                entry["chunks_done"] = chunk_number
                save_checkpoint()

        # ---- all chunks are loaded: join them into the final files ----
        current_work = "joining the chunks and saving the files of group " + group
    
        good_rows = []
        bad_rows = []
        for file_name in files:
            for chunk_number in range(1, checkpoint["files"][file_name]["total_chunks"] + 1):
                with open(chunk_path(file_name, chunk_number)) as f:
                    data = json.load(f)
                good_rows.extend(data["good"])
                bad_rows.extend(data["bad"])

        if is_sales:
            output_name = "sales_orders_" + group + ".csv"
            columns = schema["csv"]
            output_columns = schema["output_sales"]
        else:
            output_name = group + ".csv"    # store_master.csv
            columns = schema["excel"]
            output_columns = schema["output_excel"]

        if len(good_rows) > 0:
            table = pd.DataFrame(good_rows, columns=columns)
            table["run_id"] = run_id
            table[output_columns].to_csv(
                os.path.join(ingested_folder, output_name), index=False)
            print("  Saved:", output_name, "| rows:", len(good_rows))

        save_bad_rows(files, bad_rows)

    # ---- mark the files as done after everything above is executed ----

        for file_name in files:
            checkpoint["files"][file_name]["status"] = "done"
        if is_sales and group > checkpoint["watermark"]:
            checkpoint["watermark"] = group
        save_checkpoint()

        groups_processed = groups_processed + 1
        total_good_rows = total_good_rows + len(good_rows)
        total_bad_rows = total_bad_rows + len(bad_rows)
        write_log("Done: " + ", ".join(files) + " | rows ingested: " + str(len(good_rows))
                  + " | rows rejected: " + str(len(bad_rows)))

    print("Finished. Watermark:", checkpoint["watermark"])
    seconds = round((datetime.now() - run_started).total_seconds())
    write_log("==== " + run_id + " | Run finished OK | groups processed: " + str(groups_processed)
              + " | groups skipped: " + str(groups_skipped)
              + " | rows ingested: " + str(total_good_rows)
              + " | rows rejected: " + str(total_bad_rows)
              + " | watermark: " + checkpoint["watermark"]
              + " | time taken: " + str(seconds) + " sec ====")
    print("Log file:", log_path)

except (Exception, KeyboardInterrupt) as error:
    # the code stopped: write what was being done and what went wrong
    write_log("==== " + run_id + " | Run STOPPED while working on: " + current_work + " ====")
    write_log("Problem: " + type(error).__name__ + ": " + str(error))
    write_log("Rows ingested before the stop: " + str(total_good_rows)
              + " | rows rejected: " + str(total_bad_rows))
    write_log("Run again to continue from the last saved chunk.")
    raise
