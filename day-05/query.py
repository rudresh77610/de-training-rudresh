"""Run SQL on the Bronze tables.

Every Bronze table becomes a SQL table name:
  india_orders, india_store, india_product, india_exchange_rate,
  gulf_orders, gulf_store, gulf_product, gulf_exchange_rate, gulf_customer, gulf_country

Silver tables are also available, with a silver_ prefix (silver_order_lines, silver_dim_store, silver_rejects ...).

Usage:
  python3 query.py "SELECT COUNT(*) FROM gulf_orders"
  python3 query.py            (no SQL = runs a few example queries)
"""
import sys
import config
from spark_session import get_spark

TABLES = ["india_orders", "india_store", "india_product", "india_exchange_rate",
          "gulf_orders", "gulf_store", "gulf_product", "gulf_exchange_rate",
          "gulf_customer", "gulf_country"]

EXAMPLES = [
    # 1. how many rows did each load put in?
    "SELECT batch_id, COUNT(*) AS rows FROM gulf_orders GROUP BY batch_id",
    # 2. orders per country (Saudi should be about 70%)
    "SELECT country_code, COUNT(*) AS orders FROM gulf_orders GROUP BY country_code",
    # 3. open up the nested items list: one row per item
    "SELECT order_id, it.item_id, it.quantity, it.item_price "
    "FROM gulf_orders LATERAL VIEW explode(items) t AS it LIMIT 5",
    # 4. India orders by status (CSV values are text in Bronze)
    "SELECT status, COUNT(*) AS lines FROM india_orders GROUP BY status",
    # 5. any bad rows kept in Bronze?
    "SELECT COUNT(*) AS corrupt_rows FROM gulf_orders WHERE _corrupt_record IS NOT NULL",
]

SILVER_TABLES = ["exchange_rate", "dim_country", "dim_store", "dim_product", "dim_customer",
                 "order_lines", "silver_rejects"]
GOLD_TABLES = ["daily_sales", "customer_lifetime_value", "top10_products_by_country"]

spark = get_spark("query_bronze")

for name in TABLES:
    path = f"{config.BRONZE}/{name}"
    try:
        spark.read.format("delta").load(path).createOrReplaceTempView(name)
    except Exception:
        print(f"(table not found, skipped: {name})")

# Silver tables get a silver_ prefix, e.g. silver_order_lines
for name in SILVER_TABLES:
    view = name if name.startswith("silver_") else "silver_" + name
    try:
        spark.read.format("delta").load(f"{config.SILVER}/{name}").createOrReplaceTempView(view)
    except Exception:
        pass

# Gold tables get a gold_ prefix, e.g. gold_daily_sales
for name in GOLD_TABLES:
    try:
        spark.read.format("delta").load(f"{config.GOLD}/{name}").createOrReplaceTempView("gold_" + name)
    except Exception:
        pass

queries = [sys.argv[1]] if len(sys.argv) > 1 else EXAMPLES
for sql in queries:
    print("\n>>>", sql)
    spark.sql(sql).show(20, truncate=False)

spark.stop()
