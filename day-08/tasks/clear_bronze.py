"""Make Bronze safe to run again. Used by the spark_bronze task. Day 5 is NOT changed.

Problem: Day 5's bronze_ingest.py reads the WHOLE raw files and APPENDS them with a new batch_id.
A retry, or a backfill of 7 days, would pile up 7 copies of every row. Silver and Gold would
still be right (Silver merges by key), but Bronze would grow for nothing.

Fix: before bronze_ingest runs, delete the old rows of every Bronze table. Then bronze_ingest
loads the current files once. Run it 1 time or 7 times: Bronze holds the same rows.
The table history is kept by Delta (time travel), so nothing is lost for good.
"""
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
DAY05 = os.environ.get("DAY05_DIR", os.path.join(HERE, "..", "..", "day-05"))
sys.path.insert(0, DAY05)

import config                                # Day 5 files
from spark_session import get_spark
from delta.tables import DeltaTable

if config.STORAGE != "local":
    print("clear_bronze.py works with PIPELINE_STORAGE=local only.")
    sys.exit(1)

spark = get_spark("clear_bronze")
if os.path.isdir(config.BRONZE):
    for name in sorted(os.listdir(config.BRONZE)):
        path = os.path.join(config.BRONZE, name)
        if os.path.isdir(os.path.join(path, "_delta_log")):
            before = spark.read.format("delta").load(path).count()
            DeltaTable.forPath(spark, path).delete()          # delete every row, keep the table
            print("cleared", name, ":", before, "rows")
else:
    print("no Bronze yet, nothing to clear")
spark.stop()
