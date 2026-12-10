"""GOLD layer: business tables built from Silver. Nothing is cleaned here, we only add up.

Tables:
  daily_sales                 sales per day, country, store and product category (USD)
  customer_lifetime_value     what each customer spent in total (USD)
  top10_products_by_country   the 10 best-selling products in each country (USD)

Gold tables are rebuilt from Silver every time, so running this twice gives the same result.

Run it from the day04 folder (after silver_orders):
  python3 -m gold.gold_build
"""
from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.functions import col, row_number

import config
from spark_session import get_spark

spark = get_spark("gold_build")

# Cancelled and returned orders are not real sales. 
SALES_STATUS = ["completed", "shipped"]

# ------------------------------------------------------------------
# Read Silver. order_lines already has the store, product and customer columns.
# ------------------------------------------------------------------
order_lines = spark.read.format("delta").load(config.SILVER + "/order_lines")
sales = order_lines.where(col("status").isin(SALES_STATUS))

# a missing name still counts in the sales
sales = sales.fillna({"item_category": "unknown", "description": "unknown",
                      "store_name": "unknown", "customer_name": "unknown"})

# ------------------------------------------------------------------
# Gold 1: daily sales by country, store and product category
# ------------------------------------------------------------------
daily_sales = (sales
    .groupBy("order_date", "country_code", "store_id", "store_name", "item_category")
    .agg(F.countDistinct("order_id").alias("orders"),
         F.sum("quantity").alias("units"),
         F.round(F.sum("line_total_usd"), 2).alias("revenue_usd"))
    .withColumn("sales_month", F.date_format(col("order_date"), "yyyy-MM")))

# partitioned by sales_month, and repartition by it so each month gets ONE file
(daily_sales.repartition("sales_month")
    .write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    .partitionBy("sales_month")
    .save(config.GOLD + "/daily_sales"))

# ------------------------------------------------------------------
# Gold 2: customer lifetime value (all time, so one row per customer)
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

# small table, no partition, one file
(customer_value.coalesce(1)
    .write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    .save(config.GOLD + "/customer_lifetime_value"))

# ------------------------------------------------------------------
# Gold 3: top 10 products in each country, by revenue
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
    .save(config.GOLD + "/top10_products_by_country"))

print("daily_sales              :", daily_sales.count(), "rows")
print("customer_lifetime_value  :", customer_value.count(), "rows")
print("top10_products_by_country:", top10.count(), "rows")

spark.stop()
