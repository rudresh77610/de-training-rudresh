"""BRONZE layer: copy the raw files into Delta tables, as they are.

We only add 3 extra columns to every table:
  ingest_ts   = when we loaded the row
  source_file = which file the row came from
  batch_id    = one id for this whole run

Run it from the day04 folder:
  python3 -m bronze.bronze_ingest                 # load everything
  python3 -m bronze.bronze_ingest gulf_orders     # load only the tables you name
  python3 -m bronze.bronze_ingest day3 india_orders   # load the files from output/day3 (has a new column)

SCHEMA DRIFT: if a later file has NEW columns, Bronze adds them to the table (mergeSchema).
Old rows get null for the new column. New columns are loaded as STRING (raw text).
A column that is missing from a file is loaded as null. Both cases are printed.
"""
import os
import sys
import uuid
from datetime import datetime

from pyspark.sql.functions import col, current_timestamp, lit

import config
from spark_session import get_spark

spark = get_spark("bronze_ingest")

# One id for this run. Example: 20261210_004530_a1b2c3
batch_id = datetime.now().strftime("%Y%m%d_%H%M%S") + "_" + uuid.uuid4().hex[:6]

# Schemas (written by hand, we never use inferSchema).
# CSV has no types, so every CSV column is STRING. Silver will cast them.
# JSON has types, so we copy them.
# _corrupt_record keeps a bad line instead of losing it.

INDIA_ORDERS = (
    "order_id STRING, order_date STRING, channel STRING, status STRING, line_no STRING, "
    "item_id STRING, description STRING, item_type STRING, item_category STRING, "
    "list_price_usd STRING, product_effective_from STRING, quantity STRING, "
    "item_price STRING, line_total_local STRING, line_total_usd STRING, "
    "store_id STRING, store_name STRING, store_city STRING, manager STRING, region STRING, "
    "store_effective_from STRING, country_code STRING, currency_code STRING, "
    "timezone STRING, aliases STRING, usd_per_unit STRING, customer_id STRING, "
    "customer_name STRING, email STRING, phone STRING, customer_country_code STRING, "
    "customer_city STRING, signup_date STRING, _corrupt_record STRING"
)
INDIA_STORE = (
    "store_id STRING, store_name STRING, country_code STRING, city_name STRING, "
    "manager STRING, region STRING, effective_from STRING, _corrupt_record STRING"
)
INDIA_PRODUCT = (
    "item_id STRING, description STRING, item_type STRING, item_category STRING, "
    "list_price STRING, effective_from STRING, _corrupt_record STRING"
)
INDIA_EXCHANGE_RATE = (
    "rate_date STRING, currency_code STRING, usd_per_unit STRING, _corrupt_record STRING"
)

GULF_ORDERS = (
    "order_id STRING, order_date STRING, store_id STRING, country_code STRING, "
    "customer_id STRING, channel STRING, status STRING, "
    "items ARRAY<STRUCT<item_id: STRING, quantity: BIGINT, item_price: DOUBLE>>, "
    "_corrupt_record STRING"
)
GULF_STORE = INDIA_STORE
GULF_PRODUCT = (
    "item_id STRING, description STRING, item_type STRING, item_category STRING, "
    "list_price DOUBLE, effective_from STRING, _corrupt_record STRING"
)
GULF_EXCHANGE_RATE = (
    "rate_date STRING, currency_code STRING, usd_per_unit DOUBLE, _corrupt_record STRING"
)
GULF_CUSTOMER = (
    "customer_id STRING, customer_name STRING, email STRING, phone STRING, "
    "country_code STRING, city_name STRING, signup_date STRING, _corrupt_record STRING"
)
GULF_COUNTRY = (
    "country_code STRING, currency_code STRING, timezone STRING, "
    "aliases ARRAY<STRING>, _corrupt_record STRING"
)

# The files to load.
# (table name, raw file, file type, schema, is the JSON file one big array?)

# The big Gulf order file is either order.jsonl (one order per line) or order.json (one array)
if os.path.exists(os.path.join(config.RAW_DIR, "order.jsonl")):
    gulf_order_file, gulf_order_is_array = "order.jsonl", False
else:
    gulf_order_file, gulf_order_is_array = "order.json", True

SOURCES = [
    ("india_orders",        "india_all_data.csv",      "csv",  INDIA_ORDERS,        False),
    ("india_store",         "india_store.csv",         "csv",  INDIA_STORE,         False),
    ("india_product",       "india_product.csv",       "csv",  INDIA_PRODUCT,       False),
    ("india_exchange_rate", "india_exchange_rate.csv", "csv",  INDIA_EXCHANGE_RATE, False),
    ("gulf_orders",         gulf_order_file,           "json", GULF_ORDERS,         gulf_order_is_array),
    ("gulf_store",          "store.json",              "json", GULF_STORE,          True),
    ("gulf_product",        "product.json",            "json", GULF_PRODUCT,        True),
    ("gulf_exchange_rate",  "exchange_rate.json",      "json", GULF_EXCHANGE_RATE,  True),
    ("gulf_customer",       "customer.json",           "json", GULF_CUSTOMER,       True),
    ("gulf_country",        "country.json",            "json", GULF_COUNTRY,        True),
]

def column_names(ddl_schema):
    """'a STRING, items ARRAY<STRUCT<x: STRING, y: INT>>' -> ['a', 'items']
    We only split on commas that are NOT inside < >, so nested types stay in one piece."""
    names, part, depth = [], "", 0
    for letter in ddl_schema + ",":
        if letter == "<":
            depth += 1
        elif letter == ">":
            depth -= 1
        if letter == "," and depth == 0:
            names.append(part.strip().split(" ")[0])
            part = ""
        else:
            part += letter
    return names


# "day3" on the command line means: read the files from output/day3
args = sys.argv[1:]
raw_dir = config.RAW_DIR
if "day3" in args:
    raw_dir = os.path.join(config.RAW_DIR, "day3")
    args.remove("day3")

# Only load the tables named on the command line (or all of them)
wanted = args

print("batch_id =", batch_id)

for table, file_name, file_type, schema, is_array in SOURCES:
    if wanted and table not in wanted:
        continue

    path = os.path.join(raw_dir, file_name)
    if not os.path.exists(path):
        print(f"SKIP  {table}: file not found -> {path}")
        continue

    # 0. schema drift: compare the columns in the file with the columns in our schema
    known_columns = column_names(schema)
    if file_type == "csv":
        file_columns = open(path).readline().strip().split(",")
    else:
        file_columns = spark.read.option("multiLine", is_array).json(path).columns
    file_columns = [c for c in file_columns if not c.startswith("_")]

    new_columns = [c for c in file_columns if c not in known_columns]
    missing_columns = [c for c in known_columns if c not in file_columns and c != "_corrupt_record"]

    if file_type == "csv":
        # CSV is read by position, so we write the schema in the SAME ORDER as the file header.
        # Known columns keep their type, new columns are STRING.
        types = dict(part.strip().split(" ", 1) for part in schema.split(","))
        schema = ", ".join(c + " " + types.get(c, "STRING") for c in file_columns) + ", _corrupt_record STRING"
    elif new_columns:
        # JSON is read by name, so we just add the new fields at the end
        extra = ", ".join(c + " STRING" for c in new_columns)
        schema = schema.replace(", _corrupt_record STRING", ", " + extra + ", _corrupt_record STRING")

    if new_columns:
        print(f"DRIFT {table}: new column(s) added -> {new_columns}")
    if missing_columns:
        print(f"DRIFT {table}: column(s) missing in this file, loaded as null -> {missing_columns}")

    # 1. read the raw file with our schema. A bad line is kept in _corrupt_record.
    reader = (spark.read.schema(schema)
              .option("mode", "PERMISSIVE")
              .option("columnNameOfCorruptRecord", "_corrupt_record"))
    if file_type == "csv":
        df = reader.option("header", True).csv(path)
    else:
        df = reader.option("multiLine", is_array).json(path)

    # 2. add the 3 extra columns
    df = df.withColumn("ingest_ts", current_timestamp())
    df = df.withColumn("source_file", col("_metadata.file_path"))
    df = df.withColumn("batch_id", lit(batch_id))

    # 3. save as a Delta table. append = keep every load (batch_id tells them apart)
    target = config.BRONZE + "/" + table
    writer = df.write.format("delta").mode("append")
    if new_columns:
        writer = writer.option("mergeSchema", "true")   # lets Delta add the new column
    writer.save(target)

    # 4. quick check: how many rows did this run write?
    saved = spark.read.format("delta").load(target).where(col("batch_id") == batch_id)
    corrupt = saved.where(col("_corrupt_record").isNotNull()).count()
    print(f"OK    {table}: {saved.count()} rows, {corrupt} corrupt  ->  {target}")

spark.stop()
