"""Show how skewed the Silver order_lines table is: rows and USD per store and per country.

Run it from the day-06 folder (venv active, MinIO running):
  python3 check_silver_skew.py
"""
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
DAY05 = os.path.join(HERE, "..", "day-05")
sys.path.insert(0, DAY05)
os.chdir(DAY05)

from pyspark.sql import functions as F
from pyspark.sql.functions import col

import config
from spark_session import get_spark

spark = get_spark("check_silver_skew")
lines = spark.read.format("delta").load(config.SILVER + "/order_lines").select(
    "store_id", "country_code", "line_total_usd")
total = lines.count()
print("total order lines:", total)


def show_top(group_column, how_many):
    top = (lines.groupBy(group_column)
                .agg(F.count("*").alias("lines"), F.round(F.sum("line_total_usd"), 0).alias("usd"))
                .orderBy(col("lines").desc())
                .limit(how_many).collect())
    print()
    print("top %d by %s" % (how_many, group_column))
    shown = 0
    for row in top:
        shown += row["lines"]
        print("  %-8s %10d lines  %5.2f%%   %14s USD" % (row[group_column], row["lines"],
                                                       100 * row["lines"] / total, row["usd"]))
    print("  top %d together: %.2f%% of all lines" % (how_many, 100 * shown / total))


show_top("store_id", 10)
show_top("country_code", 3)

stores = lines.groupBy("store_id").count()
biggest, smallest = stores.agg(F.max("count"), F.min("count")).collect()[0]
print()
print("biggest store has %.1f times the lines of the smallest store" % (biggest / smallest))

spark.stop()
