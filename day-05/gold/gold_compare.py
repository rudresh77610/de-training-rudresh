"""Same Gold logic written TWO ways, then we check that both give the same result.

  Way 1: DataFrame API   (groupBy, agg, Window ...)
  Way 2: Spark SQL       (temporary views + SELECT ... GROUP BY ...)

This script does NOT write anything. It does not touch gold_build.py or the Gold tables.
It only reads Silver order_lines and prints the comparison.

Run it from the day04 folder (after silver_orders):
  python3 -m gold.gold_compare
"""
from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.functions import col, row_number

import config
from spark_session import get_spark

spark = get_spark("gold_compare")

# same rule as gold_build.py
SALES_STATUS = ["completed", "shipped"]

order_lines = spark.read.format("delta").load(config.SILVER + "/order_lines")
order_lines.createOrReplaceTempView("order_lines")      # now SQL can use the name order_lines

# ==================================================================
# WAY 1: DataFrame API
# ==================================================================
sales_df = order_lines.where(col("status").isin(SALES_STATUS))
sales_df = sales_df.fillna({"item_category": "unknown", "description": "unknown",
                            "store_name": "unknown", "customer_name": "unknown"})

# Gold 1: daily sales
daily_sales_df = (sales_df
    .groupBy("order_date", "country_code", "store_id", "store_name", "item_category")
    .agg(F.countDistinct("order_id").alias("orders"),
         F.sum("quantity").alias("units"),
         F.round(F.sum("line_total_usd"), 2).alias("revenue_usd"))
    .withColumn("sales_month", F.date_format(col("order_date"), "yyyy-MM")))

# Gold 2: customer lifetime value
customer_value_df = (sales_df
    .groupBy("customer_id", "customer_name", "country_code")
    .agg(F.countDistinct("order_id").alias("orders"),
         F.sum("quantity").alias("units"),
         F.round(F.sum("line_total_usd"), 2).alias("lifetime_value_usd"),
         F.min("order_date").alias("first_order_date"),
         F.max("order_date").alias("last_order_date"))
    .withColumn("avg_order_value_usd", F.round(col("lifetime_value_usd") / col("orders"), 2))
    .withColumn("active_days", F.datediff(col("last_order_date"), col("first_order_date"))))

# Gold 3: top 10 products per country
product_sales_df = (sales_df
    .groupBy("country_code", "item_id", "description", "item_category")
    .agg(F.sum("quantity").alias("units"),
         F.round(F.sum("line_total_usd"), 2).alias("revenue_usd")))
best_first = Window.partitionBy("country_code").orderBy(col("revenue_usd").desc(), col("item_id"))
top10_df = (product_sales_df
    .withColumn("rank", row_number().over(best_first))
    .where(col("rank") <= 10))

# ==================================================================
# WAY 2: Spark SQL with temporary views
# ==================================================================
status_list = ", ".join("'" + s + "'" for s in SALES_STATUS)       # 'completed', 'shipped'

# the same filter and the same "unknown" for missing names (fillna = COALESCE)
spark.sql(f"""
    CREATE OR REPLACE TEMP VIEW sales AS
    SELECT order_id, order_date, country_code, store_id, customer_id, item_id, quantity, line_total_usd,
           COALESCE(store_name, 'unknown')    AS store_name,
           COALESCE(item_category, 'unknown') AS item_category,
           COALESCE(description, 'unknown')   AS description,
           COALESCE(customer_name, 'unknown') AS customer_name
    FROM order_lines
    WHERE status IN ({status_list})
""")

# Gold 1: daily sales
daily_sales_sql = spark.sql("""
    SELECT order_date, country_code, store_id, store_name, item_category,
           COUNT(DISTINCT order_id)       AS orders,
           SUM(quantity)                  AS units,
           ROUND(SUM(line_total_usd), 2)  AS revenue_usd,
           DATE_FORMAT(order_date, 'yyyy-MM') AS sales_month
    FROM sales
    GROUP BY order_date, country_code, store_id, store_name, item_category
""")

# Gold 2: customer lifetime value
spark.sql("""
    CREATE OR REPLACE TEMP VIEW customer_totals AS
    SELECT customer_id, customer_name, country_code,
           COUNT(DISTINCT order_id)       AS orders,
           SUM(quantity)                  AS units,
           ROUND(SUM(line_total_usd), 2)  AS lifetime_value_usd,
           MIN(order_date)                AS first_order_date,
           MAX(order_date)                AS last_order_date
    FROM sales
    GROUP BY customer_id, customer_name, country_code
""")
customer_value_sql = spark.sql("""
    SELECT *,
           ROUND(lifetime_value_usd / orders, 2)          AS avg_order_value_usd,
           DATEDIFF(last_order_date, first_order_date)    AS active_days
    FROM customer_totals
""")

# Gold 3: top 10 products per country
spark.sql("""
    CREATE OR REPLACE TEMP VIEW product_sales AS
    SELECT country_code, item_id, description, item_category,
           SUM(quantity)                  AS units,
           ROUND(SUM(line_total_usd), 2)  AS revenue_usd
    FROM sales
    GROUP BY country_code, item_id, description, item_category
""")
top10_sql = spark.sql("""
    SELECT * FROM (
        SELECT *, ROW_NUMBER() OVER (PARTITION BY country_code ORDER BY revenue_usd DESC, item_id) AS rank
        FROM product_sales
    ) AS ranked
    WHERE rank <= 10
""")


# ==================================================================
# COMPARE: rows that are only in one result (exceptAll keeps duplicates, so it is exact)
# ==================================================================
def compare(name, df_result, sql_result):
    sql_result = sql_result.select(df_result.columns)          # same column order
    df_count, sql_count = df_result.count(), sql_result.count()
    only_in_api = df_result.exceptAll(sql_result).count()
    only_in_sql = sql_result.exceptAll(df_result).count()
    same_types = df_result.dtypes == sql_result.dtypes
    same = (df_count == sql_count) and only_in_api == 0 and only_in_sql == 0 and same_types
    print(f"{name:27} DataFrame rows={df_count:<8} SQL rows={sql_count:<8} "
          f"only in DataFrame={only_in_api}  only in SQL={only_in_sql}  same types={same_types}"
          f"   ->  {'SAME' if same else 'DIFFERENT'}")


print()
compare("daily_sales", daily_sales_df, daily_sales_sql)
compare("customer_lifetime_value", customer_value_df, customer_value_sql)
compare("top10_products_by_country", top10_df, top10_sql)

print("\nSQL result, top 5 products in Saudi Arabia:")
top10_sql.where("country_code = 'SA'").orderBy("rank").show(5, truncate=False)

spark.stop()
