"""Count the files of every table in the lake, to find the TINY FILES problem.

For each Delta table it prints: number of files, total size, average file size.
A table with many files and a small average size (under 32 MB) is marked SMALL FILES.
For partitioned tables it also prints the files per partition.

It only reads the Delta log, not the data, so it is fast.

Run it from the day-06 folder (venv active, MinIO running):
  source ../day-05/venv/bin/activate
  python3 check_lake_files.py
  python3 check_lake_files.py before     # also saves lake_files_before.json
  python3 check_lake_files.py after      # also saves lake_files_after.json
"""
import json
import os
import re
import sys
from collections import Counter

HERE = os.path.dirname(os.path.abspath(__file__))
DAY05 = os.path.join(HERE, "..", "day-05")
sys.path.insert(0, DAY05)
os.chdir(DAY05)

from delta.tables import DeltaTable

import config
from spark_session import get_spark

TABLES = (
    ["bronze/" + t for t in ["india_orders", "india_store", "india_product", "india_exchange_rate",
                             "gulf_orders", "gulf_store", "gulf_product", "gulf_exchange_rate",
                             "gulf_customer", "gulf_country"]]
    + ["silver/" + t for t in ["exchange_rate", "dim_country", "dim_store", "dim_product",
                               "dim_customer", "order_lines", "silver_rejects"]]
    + ["gold/" + t for t in ["daily_sales", "customer_lifetime_value", "top10_products_by_country"]]
    + ["gold_tuned/" + t for t in ["daily_sales", "customer_lifetime_value", "top10_products_by_country"]]
    + ["scale_test/tlc_yellow_trips"]
)

SMALL_MB = 32        # an average file smaller than this is "small"
MANY_FILES = 20      # fewer files than this is fine, even if they are small

spark = get_spark("check_lake_files")

print("%-34s %7s %10s %10s  %s" % ("table", "files", "size MB", "avg MB", "note"))
print("-" * 80)
total_files = 0
saved = {}
for name in TABLES:
    path = config.LAKE + "/" + name
    try:
        if not DeltaTable.isDeltaTable(spark, path):
            continue
        detail = spark.sql(f"DESCRIBE DETAIL delta.`{path}`").collect()[0]
    except Exception:
        continue

    files = detail["numFiles"]
    size_mb = detail["sizeInBytes"] / 1024 / 1024
    avg_mb = size_mb / files if files else 0
    note = "SMALL FILES" if (files >= MANY_FILES and avg_mb < SMALL_MB) else ""
    total_files += files
    saved[name] = {"files": files, "size_mb": round(size_mb, 1), "avg_mb": round(avg_mb, 2)}
    print("%-34s %7d %10.1f %10.2f  %s" % (name, files, size_mb, avg_mb, note))

    # files per partition (reads the Delta log only)
    if detail["partitionColumns"]:
        per_partition = Counter()
        for file_path in spark.read.format("delta").load(path).inputFiles():
            found = re.search(r"/([^/]+=[^/]+)/", file_path)
            per_partition[found.group(1) if found else "(none)"] += 1
        for partition, count in sorted(per_partition.items()):
            print("      %-28s %7d files" % (partition, count))

print("-" * 80)
print("total files in all tables:", total_files)
print()
print("Tip: if a table says SMALL FILES, run  python3 compact_lake.py  to glue the files together.")
print("Note: the folders of MinIO itself hold many more files (every object is a folder there).")
print("      Count Delta files here, not with 'find' on the MinIO data folder.")

# save the numbers when a label is given (before or after)
if len(sys.argv) > 1:
    out_file = os.path.join(HERE, "lake_files_%s.json" % sys.argv[1])
    with open(out_file, "w") as f:
        json.dump({"recorded_at": __import__("datetime").datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                   "total_files": total_files, "tables": saved}, f, indent=2)
    print("saved:", out_file)

spark.stop()
