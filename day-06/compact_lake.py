"""Glue the tiny files of the lake tables together (Delta OPTIMIZE).

What OPTIMIZE does: it reads many small files and writes a few big ones. The data does not change.
The old small files stay in storage until VACUUM removes them (see --vacuum).

Run it from the day-06 folder (venv active, MinIO running):
  python3 compact_lake.py                      # all tables
  python3 compact_lake.py silver/order_lines   # only the tables you name
  python3 compact_lake.py --vacuum             # also delete old files that no table uses any more

--vacuum deletes files for good (only files older than 7 days that the table no longer uses).
Do not use it while another job is writing to the lake.
"""
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
DAY05 = os.path.join(HERE, "..", "day-05")
sys.path.insert(0, DAY05)
os.chdir(DAY05)

from delta.tables import DeltaTable

import config
from spark_session import get_spark

args = sys.argv[1:]
vacuum = "--vacuum" in args
wanted = [a for a in args if not a.startswith("--")]

TABLES = (
    ["bronze/" + t for t in ["india_orders", "india_store", "india_product", "india_exchange_rate",
                             "gulf_orders", "gulf_store", "gulf_product", "gulf_exchange_rate",
                             "gulf_customer", "gulf_country"]]
    + ["silver/" + t for t in ["exchange_rate", "dim_country", "dim_store", "dim_product",
                               "dim_customer", "order_lines", "silver_rejects"]]
    + ["gold/" + t for t in ["daily_sales", "customer_lifetime_value", "top10_products_by_country"]]
)
if wanted:
    TABLES = [t for t in TABLES if t in wanted]

spark = get_spark("compact_lake")


def count_files(path):
    return spark.sql(f"DESCRIBE DETAIL delta.`{path}`").collect()[0]["numFiles"]


print("%-34s %8s -> %8s" % ("table", "before", "after"))
for name in TABLES:
    path = config.LAKE + "/" + name
    if not DeltaTable.isDeltaTable(spark, path):
        continue
    before = count_files(path)
    if before > 1:
        DeltaTable.forPath(spark, path).optimize().executeCompaction()
    after = count_files(path)
    print("%-34s %8d -> %8d" % (name, before, after))
    if vacuum:
        DeltaTable.forPath(spark, path).vacuum()      # default: keep the last 7 days

spark.stop()
