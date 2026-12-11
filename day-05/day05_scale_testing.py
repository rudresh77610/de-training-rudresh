"""SCALE TESTING with the NYC TLC yellow taxi Parquet files.

Why: our retail data is about 5 million orders. The TLC files give us a lot of extra rows
(about 3 million trips per month) so we can see how the pipeline behaves with more data.

What this script does, step by step:
  1. Download the monthly Parquet file(s) from NYC TLC (skipped if the file is already here)
  2. Read each file with Spark and give every column a fixed type
  3. Add the 3 Bronze audit columns: ingest_ts, source_file, batch_id
  4. Append the rows to a Delta table: <lake>/scale_test/tlc_yellow_trips
  5. Run one small query and time it
  6. Print the results and add them to output/tlc/scale_test_results.csv

This script is separate from Bronze, Silver and Gold. It does not change them.

Run it from the day-05 folder, with the venv active and MinIO running:
  python3 day05_scale_testing.py                       # one month: 2024-01
  python3 day05_scale_testing.py 2024-01 2024-02       # more months = more rows
  python3 minio_tools.py delete scale_test/tlc_yellow_trips    # delete the test table and start again

A month that is already in the table is skipped, so running it twice does not duplicate rows.
"""
import csv
import os
import sys
import time
import urllib.request
import uuid
from datetime import datetime

from delta.tables import DeltaTable
from pyspark.sql.functions import col, current_timestamp, lit

import config
from spark_session import get_spark

URL = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{month}.parquet"
DOWNLOAD_DIR = os.path.join(config.RAW_DIR, "tlc")
TARGET = config.LAKE + "/scale_test/tlc_yellow_trips"
RESULTS_FILE = os.path.join(DOWNLOAD_DIR, "scale_test_results.csv")

# Fixed columns and types. TLC changes some types between months (for example passenger_count),
# so we cast every column to the same type. A column a month does not have becomes null.
COLUMNS = [
    ("VendorID", "int"), ("tpep_pickup_datetime", "timestamp"), ("tpep_dropoff_datetime", "timestamp"),
    ("passenger_count", "int"), ("trip_distance", "double"), ("RatecodeID", "int"),
    ("store_and_fwd_flag", "string"), ("PULocationID", "int"), ("DOLocationID", "int"),
    ("payment_type", "int"), ("fare_amount", "double"), ("extra", "double"), ("mta_tax", "double"),
    ("tip_amount", "double"), ("tolls_amount", "double"), ("improvement_surcharge", "double"),
    ("total_amount", "double"), ("congestion_surcharge", "double"), ("Airport_fee", "double"),
]

args = sys.argv[1:]
months = args or ["2024-01"]

spark = get_spark("day05_scale_testing")
batch_id = datetime.now().strftime("%Y%m%d_%H%M%S") + "_" + uuid.uuid4().hex[:6]

# ------------------------------------------------------------------
# Step 1: download the files
# ------------------------------------------------------------------
os.makedirs(DOWNLOAD_DIR, exist_ok=True)
files = {}
for month in months:
    path = os.path.join(DOWNLOAD_DIR, f"yellow_tripdata_{month}.parquet")
    if not os.path.exists(path):
        print(f"downloading {month} ...")
        try:
            urllib.request.urlretrieve(URL.format(month=month), path + ".part")
            os.rename(path + ".part", path)
        except Exception as error:
            print(f"SKIP  {month}: download failed -> {error}")
            continue
    files[month] = path
    print(f"file  {month}: {os.path.getsize(path) / 1024 / 1024:.1f} MB")

# months already loaded (so a second run does not add the same rows again)
already_loaded = set()
if DeltaTable.isDeltaTable(spark, TARGET):
    for row in spark.read.format("delta").load(TARGET).select("source_file").distinct().collect():
        already_loaded.add(os.path.basename(row["source_file"]))

# ------------------------------------------------------------------
# Steps 2 to 4: read, fix the types, add audit columns, append to Delta
# ------------------------------------------------------------------
load_seconds = 0.0
rows_loaded = 0
for month, path in files.items():
    file_name = os.path.basename(path)
    if file_name in already_loaded:
        print(f"SKIP  {month}: already in the table")
        continue

    started = time.perf_counter()
    df = spark.read.parquet(path)
    df = df.select(*[col(name).cast(kind).alias(name) for name, kind in COLUMNS])
    df = df.withColumn("ingest_ts", current_timestamp())
    df = df.withColumn("source_file", lit(path))
    df = df.withColumn("batch_id", lit(batch_id))
    df.write.format("delta").mode("append").save(TARGET)
    seconds = time.perf_counter() - started

    count = spark.read.format("delta").load(TARGET).where(col("source_file") == path).count()
    print(f"OK    {month}: {count} rows in {seconds:.1f} seconds")
    load_seconds += seconds
    rows_loaded += count

# ------------------------------------------------------------------
# Step 5: one small query, timed
# ------------------------------------------------------------------
if not DeltaTable.isDeltaTable(spark, TARGET):
    print("Nothing was loaded. Check the download messages above.")
    spark.stop()
    sys.exit(1)

table = spark.read.format("delta").load(TARGET)
started = time.perf_counter()
by_payment = (table.groupBy("payment_type")
                   .count()
                   .orderBy(col("count").desc())
                   .collect())
query_seconds = time.perf_counter() - started

total_rows = table.count()
detail = spark.sql(f"DESCRIBE DETAIL delta.`{TARGET}`").collect()[0]

# ------------------------------------------------------------------
# Step 6: print and save
# ------------------------------------------------------------------
print()
print("======== SCALE TEST ========")
print("months in this run   :", list(files))
print("rows added this run  :", rows_loaded)
print("load time (seconds)  :", round(load_seconds, 1))
if load_seconds > 0:
    print("rows per second      :", int(rows_loaded / load_seconds))
print("total rows in table  :", total_rows)
print("files in the table   :", detail["numFiles"])
print("table size (MB)      :", round(detail["sizeInBytes"] / 1024 / 1024, 1))
print("groupBy query (sec)  :", round(query_seconds, 1))
print("top payment types    :", [(r["payment_type"], r["count"]) for r in by_payment[:3]])

new_file = not os.path.exists(RESULTS_FILE)
with open(RESULTS_FILE, "a", newline="") as f:
    writer = csv.writer(f)
    if new_file:
        writer.writerow(["time", "batch_id", "months", "rows_added", "load_seconds", "total_rows",
                         "files", "size_mb", "query_seconds"])
    writer.writerow([datetime.now().strftime("%Y-%m-%d %H:%M:%S"), batch_id, " ".join(files),
                     rows_loaded, round(load_seconds, 1), total_rows, detail["numFiles"],
                     round(detail["sizeInBytes"] / 1024 / 1024, 1), round(query_seconds, 1)])
print("saved to:", RESULTS_FILE)

spark.stop()
