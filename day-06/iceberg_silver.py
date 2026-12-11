"""Write the Silver order_lines table as an ICEBERG table, then show snapshots and partition evolution.

The Delta table (day-05) is only READ. The Iceberg copy goes to its own place:
  <lake>/iceberg/silver/order_lines     (an Iceberg "Hadoop catalog" named "iceberg")

What it does, step by step:
  1. Load the first month   -> creates the table, partitioned by order_month        (snapshot 1)
  2. Load the second month  -> append                                                (snapshot 2)
  3. SHOW SNAPSHOTS, and time travel to snapshot 1
  4. PARTITION EVOLUTION: add country_code to the partitioning (no data is rewritten)
  5. Load the rest of the months -> new files use the new partitioning               (snapshot 3)
  6. Show that old files keep the old partition spec and new files use the new one
  7. Check that the Iceberg table has the same number of rows as the Delta table

Run it from the day-06 folder (venv active, MinIO running, internet for the first run to download the jar):
  source ../day-05/venv/bin/activate
  python3 iceberg_silver.py            # first run
  python3 iceberg_silver.py --fresh    # delete the Iceberg copy (data files too) and start again

Note: a Hadoop catalog is fine for learning. For real use, Iceberg needs a proper catalog
(for example a REST catalog), because object storage has no safe atomic rename.
"""
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
DAY05 = os.path.join(HERE, "..", "day-05")
sys.path.insert(0, DAY05)
os.chdir(DAY05)

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

import config

ICEBERG_JAR = "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.11.0"   # matches Spark 3.5 / Scala 2.12
WAREHOUSE = config.LAKE + "/iceberg"
TABLE = "iceberg.silver.order_lines"
fresh = "--fresh" in sys.argv

# ------------------------------------------------------------------
# Spark session: the same settings as day-05/spark_session.py, plus an Iceberg catalog
# ------------------------------------------------------------------
builder = (
    SparkSession.builder.master("local[*]")
    .appName("iceberg_silver")
    .config("spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension,"
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .config("spark.sql.catalog.iceberg", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.iceberg.type", "hadoop")
    .config("spark.sql.catalog.iceberg.warehouse", WAREHOUSE)
    .config("spark.driver.memory", "6g")
    .config("spark.sql.shuffle.partitions", "16")
)
packages = [ICEBERG_JAR]
if config.STORAGE == "minio":
    builder = (
        builder
        .config("spark.hadoop.fs.s3a.endpoint", config.MINIO_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", config.MINIO_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key", config.MINIO_SECRET_KEY)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    )
    packages.append("org.apache.hadoop:hadoop-aws:3.3.4")

spark = configure_spark_with_delta_pip(builder, extra_packages=packages).getOrCreate()
spark.sparkContext.setLogLevel("WARN")


def show(title, sql):
    print("\n" + title)
    spark.sql(sql).show(truncate=False)


# ------------------------------------------------------------------
# Read the Delta Silver table (it is not changed)
# ------------------------------------------------------------------
delta_silver = spark.read.format("delta").load(config.SILVER + "/order_lines")
months = sorted(r["order_month"] for r in delta_silver.select("order_month").distinct().collect())
print("months in Silver:", months)
if len(months) < 3:
    print("This demo needs at least 3 months in Silver. Found", len(months))
    spark.stop()
    sys.exit(1)

spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg.silver")
table_exists = spark.catalog.tableExists(TABLE)
if table_exists and fresh:
    spark.sql(f"DROP TABLE {TABLE} PURGE")          # removes the Iceberg copy and its files (not the Delta table)
    table_exists = False
if table_exists:
    print(f"\n{TABLE} already exists. Run with --fresh to delete the Iceberg copy and start again.")
    spark.stop()
    sys.exit(1)


def month_rows(month_list):
    return delta_silver.where(col("order_month").isin(month_list))


# ------------------------------------------------------------------
# 1 and 2: create the table (first month), then append the second month
# ------------------------------------------------------------------
print("\n1. creating the Iceberg table with month", months[0], "(partitioned by order_month) ...")
month_rows([months[0]]).writeTo(TABLE).partitionedBy(col("order_month")).create()

print("2. appending month", months[1], "...")
month_rows([months[1]]).writeTo(TABLE).append()

# ------------------------------------------------------------------
# 3: snapshots and time travel
# ------------------------------------------------------------------
snapshots_sql = f"""
    SELECT snapshot_id, committed_at, operation,
           summary['added-records'] AS added_records, summary['total-records'] AS total_records
    FROM {TABLE}.snapshots ORDER BY committed_at"""
show("3. SNAPSHOTS (every write is one snapshot)", snapshots_sql)

first_snapshot = spark.sql(f"SELECT snapshot_id FROM {TABLE}.snapshots ORDER BY committed_at").collect()[0][0]
rows_then = spark.sql(f"SELECT COUNT(*) FROM {TABLE} VERSION AS OF {first_snapshot}").collect()[0][0]
rows_now = spark.sql(f"SELECT COUNT(*) FROM {TABLE}").collect()[0][0]
print(f"   time travel: at snapshot {first_snapshot} the table had {rows_then} rows, now it has {rows_now} rows")

# ------------------------------------------------------------------
# 4: partition evolution
# ------------------------------------------------------------------
print("\n4a. partitioning BEFORE the change")
spark.sql(f"DESCRIBE TABLE EXTENDED {TABLE}").where(col("col_name").startswith("Part")).show(truncate=False)

try:
    spark.sql(f"ALTER TABLE {TABLE} ADD PARTITION FIELD country_code")      # metadata change only, no files are rewritten
except Exception as error:
    print("ALTER TABLE ... ADD PARTITION FIELD failed:", str(error)[:300])
    print("This needs the Iceberg SQL extension. Check that the session has IcebergSparkSessionExtensions.")
    spark.stop()
    sys.exit(1)

print("\n4b. partitioning AFTER the change")
spark.sql(f"DESCRIBE TABLE EXTENDED {TABLE}").where(col("col_name").startswith("Part")).show(truncate=False)

# ------------------------------------------------------------------
# 5: load the rest of the months with the new partitioning
# ------------------------------------------------------------------
print("5. appending the remaining month(s):", months[2:], "...")
month_rows(months[2:]).writeTo(TABLE).append()

show("5b. SNAPSHOTS now (partition evolution itself made no snapshot)", snapshots_sql)

# ------------------------------------------------------------------
# 6: old files keep the old spec, new files use the new spec
# ------------------------------------------------------------------
show("6a. files per partition spec (spec_id 0 = old, spec_id 1 = new)",
     f"SELECT spec_id, COUNT(*) AS files, SUM(record_count) AS rows FROM {TABLE}.files GROUP BY spec_id ORDER BY spec_id")
show("6b. partitions in each spec",
     f"""SELECT spec_id, partition, COUNT(*) AS files, SUM(record_count) AS rows
         FROM {TABLE}.files GROUP BY spec_id, partition ORDER BY spec_id, partition""")
show("6c. one query reads both layouts (rows for country IN, per month)",
     f"SELECT order_month, COUNT(*) AS rows FROM {TABLE} WHERE country_code = 'IN' GROUP BY order_month ORDER BY order_month")

# ------------------------------------------------------------------
# 7: same data as the Delta table?
# ------------------------------------------------------------------
delta_rows = delta_silver.count()
iceberg_rows = spark.sql(f"SELECT COUNT(*) FROM {TABLE}").collect()[0][0]
print("7. rows in Delta Silver:", delta_rows, "| rows in Iceberg copy:", iceberg_rows,
      "|", "SAME" if delta_rows == iceberg_rows else "DIFFERENT !")

spark.stop()
