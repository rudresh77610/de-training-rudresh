"""Look inside a Delta table.

  python3 view_table.py bronze/gulf_orders
  python3 view_table.py bronze/india_orders 10      # show 10 rows
"""
import sys
import config
from spark_session import get_spark

table = sys.argv[1] if len(sys.argv) > 1 else "bronze/gulf_orders"
rows = int(sys.argv[2]) if len(sys.argv) > 2 else 5

spark = get_spark("view_table")
df = spark.read.format("delta").load(f"{config.LAKE}/{table}")

print("Schema:")
df.printSchema()
print("Row count:", df.count())
df.show(rows, truncate=False)

# which loads are in this table?
if "batch_id" in df.columns:
    df.groupBy("batch_id").count().show(truncate=False)
spark.stop()
