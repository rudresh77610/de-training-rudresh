"""A TUNED copy of the Gold job. day-05/gold/gold_build.py is NOT changed.

Same three tables, same numbers, but written to a separate place so the two can be compared:
  <lake>/gold_tuned/daily_sales, customer_lifetime_value, top10_products_by_country

What is different from the original (each change is small and has a reason):
  1. Spark settings: Adaptive Query Execution (AQE) on, with skew handling and small-partition merging.
     AQE joins small shuffle partitions together, which means fewer tiny tasks and fewer tiny files.
  2. Read only the 13 columns Gold needs (order_lines has 38).
  3. Read Silver ONCE and keep it (persist). The original reads it from MinIO three times.
  4. Pre-compute the "sales" table once, then build the three tables from it.

This script has NO join, so there is no join skew to fix here. The hot stores only matter for
groupBy keys that contain store_id. daily_sales also groups by order_date, which splits a hot store
into about 90 groups, so that one is not badly skewed. Measure first (check_silver_skew.py).

Run it from the day-06 folder (venv active, MinIO running):
  python3 gold_build_tuned.py
And to record the numbers:
  python3 baseline_gold.py tuned
"""
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
DAY05 = os.path.join(HERE, "..", "day-05")
sys.path.insert(0, DAY05)
os.chdir(DAY05)

from pyspark import StorageLevel
from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.functions import col, row_number

import config
from spark_session import get_spark

spark = get_spark("gold_build_tuned")

# ------------------------------------------------------------------
# 1. Spark settings (these can be changed while the session is running)
# ------------------------------------------------------------------
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")      # merge tiny shuffle partitions
spark.conf.set("spark.sql.adaptive.advisoryPartitionSize", "64m")            # aim for about 64 MB per task
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")                # split huge partitions in joins
spark.conf.set("spark.sql.shuffle.partitions", "64")                         # AQE merges them back if too many

TUNED_GOLD = config.LAKE + "/gold_tuned"
SALES_STATUS = ["completed", "shipped"]

# ------------------------------------------------------------------
# 2. Read only the columns we need, 3. and keep them for the three tables
# ------------------------------------------------------------------
needed = ["order_id", "order_date", "status", "country_code", "store_id", "store_name",
          "item_id", "description", "item_category", "customer_id", "customer_name",
          "quantity", "line_total_usd"]
sales = (spark.read.format("delta").load(config.SILVER + "/order_lines")
              .select(*needed)
              .where(col("status").isin(SALES_STATUS))
              .fillna({"item_category": "unknown", "description": "unknown",
                       "store_name": "unknown", "customer_name": "unknown"})
              .persist(StorageLevel.MEMORY_AND_DISK))      # spills to disk if it does not fit in memory

# ------------------------------------------------------------------
# Gold 1: daily sales
# ------------------------------------------------------------------
daily_sales = (sales
    .groupBy("order_date", "country_code", "store_id", "store_name", "item_category")
    .agg(F.countDistinct("order_id").alias("orders"),
         F.sum("quantity").alias("units"),
         F.round(F.sum("line_total_usd"), 2).alias("revenue_usd"))
    .withColumn("sales_month", F.date_format(col("order_date"), "yyyy-MM")))

(daily_sales.repartition("sales_month")
    .write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    .partitionBy("sales_month")
    .save(TUNED_GOLD + "/daily_sales"))

# ------------------------------------------------------------------
# Gold 2: customer lifetime value
# ------------------------------------------------------------------
customer_value = (sales
    .groupBy("customer_id", "customer_name", "country_code")
    .agg(F.countDistinct("order_id").alias("orders"),
         F.sum("quantity").alias("units"),
         F.round(F.sum("line_total_usd"), 2).alias("lifetime_value_usd"),
         F.min("order_date").alias("first_order_date"),
         F.max("order_date").alias("last_order_date"))
    .withColumn("avg_order_value_usd", F.round(col("lifetime_value_usd") / col("orders"), 2))
    .withColumn("active_days", F.datediff(col("last_order_date"), col("first_order_date"))))

(customer_value.coalesce(1)
    .write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    .save(TUNED_GOLD + "/customer_lifetime_value"))

# ------------------------------------------------------------------
# Gold 3: top 10 products by country
# ------------------------------------------------------------------
product_sales = (sales
    .groupBy("country_code", "item_id", "description", "item_category")
    .agg(F.sum("quantity").alias("units"),
         F.round(F.sum("line_total_usd"), 2).alias("revenue_usd")))

best_first = Window.partitionBy("country_code").orderBy(col("revenue_usd").desc(), col("item_id"))
top10 = (product_sales
    .withColumn("rank", row_number().over(best_first))
    .where(col("rank") <= 10))

(top10.coalesce(1)
    .write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    .save(TUNED_GOLD + "/top10_products_by_country"))

sales.unpersist()

# ------------------------------------------------------------------
# Check: do the tuned tables give the same numbers as the original Gold tables?
# ------------------------------------------------------------------
print()
for name, total_column in [("daily_sales", "revenue_usd"),
                           ("customer_lifetime_value", "lifetime_value_usd"),
                           ("top10_products_by_country", "revenue_usd")]:
    tuned = spark.read.format("delta").load(TUNED_GOLD + "/" + name)
    tuned_rows = tuned.count()
    tuned_total = tuned.agg(F.round(F.sum(total_column), 2)).collect()[0][0]
    try:
        original = spark.read.format("delta").load(config.GOLD + "/" + name)
        original_rows = original.count()
        original_total = original.agg(F.round(F.sum(total_column), 2)).collect()[0][0]
        verdict = "SAME" if (tuned_rows, tuned_total) == (original_rows, original_total) else "DIFFERENT !"
        print("%-28s tuned %8d rows %16s | original %8d rows %16s | %s" %
              (name, tuned_rows, tuned_total, original_rows, original_total, verdict))
    except Exception:
        print("%-28s tuned %8d rows %16s | original Gold table not found" % (name, tuned_rows, tuned_total))

spark.stop()
