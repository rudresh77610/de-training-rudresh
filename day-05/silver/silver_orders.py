"""SILVER layer: clean the Bronze orders and save them as ONE wide Delta table (order_lines).

What this script does, step by step:
  1. Read the Bronze tables (India CSV orders + Gulf JSON orders)
  2. Flatten the nested JSON items (one row per order line)
  3. Trim text, fix country codes, cast types
  4. Drop duplicates (latest record wins) with a window function
  5. Add product, store, country, customer and exchange-rate columns from the Silver masters
  6. Check the rules. Bad rows go to the silver_rejects table
  7. Save the good rows with Delta MERGE INTO. The table is partitioned by order_month.

Run it from the day04 folder (after silver_masters):
  python3 -m silver.silver_orders
"""
from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.functions import (col, lower, when, lit, to_date, posexplode_outer,
                                   row_number, current_timestamp)

import config
from lake_utils import (trim_text_columns, fix_country_codes, build_rejects,
                        save_with_merge, compact_files, GOOD_COUNTRIES)
from spark_session import get_spark

spark = get_spark("silver_orders")

SILVER_ORDERS = config.SILVER + "/order_lines"
SILVER_REJECTS = config.SILVER + "/silver_rejects"

# ------------------------------------------------------------------
# Step 1: read Bronze
# ------------------------------------------------------------------
india = spark.read.format("delta").load(config.BRONZE + "/india_orders")
gulf = spark.read.format("delta").load(config.BRONZE + "/gulf_orders")

# ------------------------------------------------------------------
# Step 2: make both sources look the same (one row per order line)
# ------------------------------------------------------------------
india_columns = ["order_id", "order_date", "store_id", "country_code", "customer_id",
                 "channel", "status", "line_no", "item_id", "quantity", "item_price"]
# Bronze may have new columns (example: promo_code). Silver does NOT take them, we pick columns by name.

india_lines = india.select(
    *india_columns,
    lit("india_csv").alias("source_system"),
    "ingest_ts", "source_file", "batch_id", "_corrupt_record",
)

# The Gulf order has a list called "items". explode makes one row per item.
gulf_exploded = gulf.select(
    "order_id", "order_date", "store_id", "country_code", "customer_id",
    "channel", "status", "ingest_ts", "source_file", "batch_id", "_corrupt_record",
    posexplode_outer("items").alias("pos", "item"),   # pos = 0, 1, 2 ... ; item = the item
)
gulf_lines = gulf_exploded.select(
    "order_id", "order_date", "store_id", "country_code", "customer_id",
    "channel", "status",
    (col("pos") + 1).alias("line_no"),
    col("item.item_id").alias("item_id"),
    col("item.quantity").alias("quantity"),
    col("item.item_price").alias("item_price"),
    lit("gulf_json").alias("source_system"),
    "ingest_ts", "source_file", "batch_id", "_corrupt_record",
)

lines = india_lines.unionByName(gulf_lines)

# ------------------------------------------------------------------
# Step 3: clean the data
# ------------------------------------------------------------------
# 3a. trim text. Empty text becomes null.
lines = trim_text_columns(lines, ["order_id", "order_date", "store_id", "country_code",
                                  "customer_id", "channel", "status", "item_id"])

# 3b. standardise country codes: "uae" -> "AE", "India" -> "IN"
lines = fix_country_codes(lines, "country_code")

# 3c. lower case for channel and status
lines = lines.withColumn("channel", lower(col("channel")))
lines = lines.withColumn("status", lower(col("status")))

# 3d. cast to the right types
lines = lines.withColumn("order_date", to_date(col("order_date"), "yyyy-MM-dd"))
lines = lines.withColumn("line_no", col("line_no").cast("int"))
lines = lines.withColumn("quantity", col("quantity").cast("int"))
lines = lines.withColumn("item_price", col("item_price").cast("double"))

# ------------------------------------------------------------------
# Step 4: take out rows we cannot use, then remove duplicates
# ------------------------------------------------------------------
# 4a. rows that Bronze already marked as corrupt
corrupt_rows = (lines.where(col("_corrupt_record").isNotNull())
                     .withColumn("reject_reason", lit("corrupt record from bronze")))
lines = lines.where(col("_corrupt_record").isNull())

# 4b. rows with no order_id or item_id (we cannot tell which row it is)
no_key = col("order_id").isNull() | col("item_id").isNull()
missing_key_rows = (lines.where(no_key)
                         .withColumn("reject_reason", lit("order_id or item_id is missing")))
lines = lines.where(~no_key)

# 4c. same order line twice? Keep only the newest one.
newest_first = (Window.partitionBy("order_id", "item_id")
                      .orderBy(col("ingest_ts").desc(), col("batch_id").desc()))
lines = lines.withColumn("row_num", row_number().over(newest_first))
lines = lines.where(col("row_num") == 1).drop("row_num")

# ------------------------------------------------------------------
# Step 5: add the columns from the Silver masters (all columns are kept)
# ------------------------------------------------------------------
def silver_table(name):
    return spark.read.format("delta").load(config.SILVER + "/" + name)

products = silver_table("dim_product").select(
    "item_id", "description", "item_type", "item_category",
    col("list_price").alias("list_price_usd"),
    col("effective_from").alias("product_effective_from"))

stores = silver_table("dim_store").select(
    "store_id", "store_name",
    col("city_name").alias("store_city"),
    "manager", "region",
    col("effective_from").alias("store_effective_from"))

countries = silver_table("dim_country").select("country_code", "currency_code", "timezone", "aliases")

customers = silver_table("dim_customer").select(
    "customer_id", "customer_name", "email", "phone",
    col("country_code").alias("customer_country_code"),
    col("city_name").alias("customer_city"),
    "signup_date")

rates = silver_table("exchange_rate").select(
    col("rate_date").alias("rate_date_r"),
    col("currency_code").alias("currency_r"),
    "usd_per_unit")

lines = (lines.join(products, "item_id", "left")
              .join(stores, "store_id", "left")
              .join(countries, "country_code", "left")
              .join(customers, "customer_id", "left"))

lines = lines.join(
    rates,
    (lines["order_date"] == rates["rate_date_r"]) & (lines["currency_code"] == rates["currency_r"]),
    "left").drop("rate_date_r", "currency_r")

# amounts in local money and in USD
lines = lines.withColumn("line_total_local", F.round(col("quantity") * col("item_price"), 2))
lines = lines.withColumn("line_total_usd", F.round(col("line_total_local") * col("usd_per_unit"), 2))
# order_month is our partition column. Example: 2026-10
lines = lines.withColumn("order_month", F.date_format(col("order_date"), "yyyy-MM"))

# ------------------------------------------------------------------
# Step 6: check the rules. The first rule that fails gives the reason.
# ------------------------------------------------------------------
lines = lines.withColumn(
    "reject_reason",
    when(col("order_date").isNull(), "order_date is missing or not a date")
    .when(col("country_code").isNull() | ~col("country_code").isin(GOOD_COUNTRIES), "unknown country_code")
    .when(col("quantity").isNull() | (col("quantity") <= 0), "quantity must be more than 0")
    .when(col("item_price").isNull() | (col("item_price") <= 0), "item_price must be more than 0"),
)

good_rows = lines.where(col("reject_reason").isNull()).drop("reject_reason")
failed_rows = lines.where(col("reject_reason").isNotNull())

# every column of the original India file, plus order_month and the audit columns
final_columns = [
    "order_id", "order_date", "order_month", "channel", "status", "line_no",
    "item_id", "description", "item_type", "item_category", "list_price_usd",
    "product_effective_from", "quantity", "item_price", "line_total_local", "line_total_usd",
    "store_id", "store_name", "store_city", "manager", "region", "store_effective_from",
    "country_code", "currency_code", "timezone", "aliases", "usd_per_unit",
    "customer_id", "customer_name", "email", "phone", "customer_country_code",
    "customer_city", "signup_date",
    "source_system", "ingest_ts", "source_file", "batch_id",
]
good_rows = good_rows.select(*final_columns, current_timestamp().alias("silver_ts")).cache()

# failed_rows has extra columns (products, stores ...). Keep only the columns the other two have.
failed_rows = failed_rows.select(corrupt_rows.columns)
bad_rows = corrupt_rows.unionByName(missing_key_rows).unionByName(failed_rows)
rejects = build_rejects(
    bad_rows, "order_lines", ["order_id", "item_id"],
    ["order_id", "order_date", "store_id", "country_code", "customer_id",
     "channel", "status", "line_no", "item_id", "quantity", "item_price"]).cache()

# ------------------------------------------------------------------
# Step 7: save with MERGE INTO
# ------------------------------------------------------------------
# Partitioned by order_month. A re-run updates rows, it never duplicates them.
result1 = save_with_merge(spark, good_rows, SILVER_ORDERS, ["order_id", "item_id"],
                          partition_column="order_month")
result2 = save_with_merge(spark, rejects, SILVER_REJECTS, ["reject_key"], only_if_newer=False)

# MERGE can leave small files behind. Glue them together.
compact_files(spark, SILVER_ORDERS)

print(f"order_lines   : {good_rows.count()} good rows  ({result1})  ->  {SILVER_ORDERS}")
print(f"silver_rejects: {rejects.count()} rejected rows ({result2})  ->  {SILVER_REJECTS}")

spark.stop()
