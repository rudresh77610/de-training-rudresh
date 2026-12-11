"""Spark tuning demo on the day-06 skewed file.

PART 1  spark.sql.shuffle.partitions : the same groupBy with 2, 8, 16, 200 and 1000 shuffle partitions
PART 2  repartition vs coalesce      : partition sizes, the plan, and the "coalesce(1) too early" trap
PART 3  Parquet column pruning, predicate pushdown and partition pruning (with the plan and the MB read)

Run it from the day-06 folder (venv active). It needs only Spark, no MinIO:
  source ../day-05/venv/bin/activate
  python3 generate_skewed_data.py        # once
  python3 tuning_demo.py

Every number comes from Spark's own web API (the same numbers as the Spark UI, http://localhost:4040).
The Parquet copies are written to output/parquet_demo/ (the folder can be deleted any time).
"""
import io
import json
import os
import re
import sys
import time
import urllib.request
from contextlib import redirect_stdout

os.environ.setdefault("PIPELINE_STORAGE", "local")        # no MinIO needed

HERE = os.path.dirname(os.path.abspath(__file__))
DAY05 = os.path.join(HERE, "..", "day-05")
sys.path.insert(0, DAY05)

from pyspark.sql import functions as F
from pyspark.sql.functions import col, spark_partition_id

from spark_session import get_spark

spark = get_spark("tuning_demo")
API = spark.sparkContext.uiWebUrl + "/api/v1/applications/" + spark.sparkContext.applicationId
CORES = spark.sparkContext.defaultParallelism


def get_json(path):
    with urllib.request.urlopen(API + path, timeout=30) as response:
        return json.loads(response.read().decode())


def stage_keys():
    return {(s["stageId"], s["attemptId"]) for s in get_json("/stages")}


def measure(action):
    """Run the action. Return the time and what the new stages read and wrote (from Spark's web API)."""
    old = stage_keys()
    started = time.perf_counter()
    action()
    seconds = time.perf_counter() - started
    new = [s for s in get_json("/stages")
           if (s["stageId"], s["attemptId"]) not in old and s["status"] == "COMPLETE"]
    mb = 1024 * 1024
    return {
        "seconds": seconds,
        "stages": len(new),
        "tasks": sum(s["numTasks"] for s in new),
        "biggest_stage_tasks": max([s["numTasks"] for s in new] or [0]),
        "input_mb": sum(s["inputBytes"] for s in new) / mb,
        "shuffle_read_mb": sum(s["shuffleReadBytes"] for s in new) / mb,
        "shuffle_write_mb": sum(s["shuffleWriteBytes"] for s in new) / mb,
    }


def plan_text(dataframe):
    buffer = io.StringIO()
    with redirect_stdout(buffer):
        dataframe.explain()
    return buffer.getvalue()


def run_noop(dataframe):
    """Run the whole query but write nothing. It forces Spark to read and process the data."""
    dataframe.write.format("noop").mode("overwrite").save()


def rows_per_partition(dataframe):
    sizes = sorted(r["count"] for r in dataframe.groupBy(spark_partition_id().alias("p")).count().collect())
    return sizes


# ------------------------------------------------------------------
# Data: orders as a DataFrame (typed), plus Parquet copies
# ------------------------------------------------------------------
orders = (spark.read.option("header", True).csv(os.path.join(HERE, "output", "orders_skewed.csv"))
               .withColumn("order_date", col("order_date").cast("date"))
               .withColumn("quantity", col("quantity").cast("int"))
               .withColumn("item_price", col("item_price").cast("double"))
               .withColumn("amount", F.round(col("quantity") * col("item_price"), 2))
               .withColumn("order_month", F.date_format(col("order_date"), "yyyy-MM")))

PARQUET = os.path.join(HERE, "output", "parquet_demo")
PQ_UNSORTED = os.path.join(PARQUET, "unsorted")
PQ_SORTED = os.path.join(PARQUET, "sorted_by_store")
PQ_BY_MONTH = os.path.join(PARQUET, "partitioned_by_month")

spark.conf.set("spark.sql.adaptive.enabled", "false")        # fixed task counts, so the effect of each setting is clear
spark.conf.set("spark.sql.shuffle.partitions", "16")
if not os.path.exists(PQ_SORTED):
    print("writing the Parquet copies (once) ...")
    orders.write.mode("overwrite").parquet(PQ_UNSORTED)
    orders.orderBy("store_id").write.mode("overwrite").parquet(PQ_SORTED)                 # sorted: row groups have narrow min/max
    orders.write.mode("overwrite").partitionBy("order_month").parquet(PQ_BY_MONTH)        # one folder per month
pq = spark.read.parquet(PQ_SORTED)
print("rows:", pq.count(), "| cores on this Mac:", CORES)

# ==================================================================
# PART 1: spark.sql.shuffle.partitions
# ==================================================================
print("\n" + "=" * 74)
print("PART 1: spark.sql.shuffle.partitions (AQE off, so the number is exact)")
print("=" * 74)
print("%-22s %8s %8s %12s" % ("setting", "seconds", "tasks", "shuffle MB"))
for n in [2, 8, 16, 200, 1000]:
    spark.conf.set("spark.sql.shuffle.partitions", str(n))
    result = measure(lambda: run_noop(pq.groupBy("store_id").agg(F.count("*"), F.sum("amount"))))
    print("%-22s %8.1f %8d %12.1f" % ("shuffle.partitions=%d" % n, result["seconds"],
                                      result["biggest_stage_tasks"], result["shuffle_read_mb"]))
spark.conf.set("spark.sql.shuffle.partitions", "200")
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
result = measure(lambda: run_noop(pq.groupBy("store_id").agg(F.count("*"), F.sum("amount"))))
print("%-22s %8.1f %8d %12.1f   <- AQE merges the tiny partitions" %
      ("200 + AQE", result["seconds"], result["biggest_stage_tasks"], result["shuffle_read_mb"]))
spark.conf.set("spark.sql.adaptive.enabled", "false")
spark.conf.set("spark.sql.shuffle.partitions", "16")
print("Rule of thumb: about 100 to 200 MB per shuffle partition, and at least 2 to 4 times the cores.")
print("Too few = big tasks and spill. Too many = thousands of tiny tasks and tiny output files.")

# ==================================================================
# PART 2: repartition vs coalesce
# ==================================================================
print("\n" + "=" * 74)
print("PART 2: repartition vs coalesce")
print("=" * 74)
base = pq.repartition(16)                                   # start from 16 even partitions


def describe(label, dataframe):
    plan = plan_text(dataframe)
    if "Coalesce" in plan:
        kind = "Coalesce (no shuffle)"
    elif "hashpartitioning" in plan:
        kind = "Exchange hashpartitioning (shuffle by column)"
    elif "RoundRobinPartitioning" in plan:
        kind = "Exchange RoundRobinPartitioning (shuffle, even)"
    else:
        kind = "no change"
    sizes = rows_per_partition(dataframe)
    print("  %-28s %2d partitions | rows min %7d  median %7d  max %7d | %s" %
          (label, len(sizes), sizes[0], sizes[len(sizes) // 2], sizes[-1], kind))


describe("16 partitions (start)", base)
describe("coalesce(4)", base.coalesce(4))
describe("repartition(4)", base.repartition(4))
describe("repartition(4, 'store_id')", base.repartition(4, "store_id"))
print("  -> repartition('store_id') puts the 5 hot stores into a few big partitions (skew).")
print("  -> coalesce only merges neighbours: cheap, can only REDUCE the number. repartition(n) makes them even.")

print("\n  The coalesce(1) trap: a heavy step BEFORE coalesce(1) runs in ONE task.")
expensive = F.concat_ws("|", "order_id", "store_id", "customer_id")
for _ in range(6):
    expensive = F.sha2(expensive, 256)                       # makes every row costly to compute
heavy = pq.withColumn("h", expensive)
for label, dataframe in [("heavy step, then coalesce(1)", heavy.coalesce(1)),
                         ("heavy step, then repartition(1)", heavy.repartition(1))]:
    result = measure(lambda: run_noop(dataframe))
    print("  %-34s %6.1f seconds | most tasks in one stage: %d" %
          (label, result["seconds"], result["biggest_stage_tasks"]))
print("  -> coalesce(1) pulls the heavy step into 1 task. repartition(1) keeps it parallel, then shuffles once.")
print("  Use coalesce at the END to reduce files. Use repartition to increase, to even out, or to protect parallelism.")

# ==================================================================
# PART 3: Parquet column pruning, predicate pushdown, partition pruning
# ==================================================================
print("\n" + "=" * 74)
print("PART 3: Parquet column pruning and predicate pushdown")
print("=" * 74)


def scan_line(dataframe):
    """Print the parts of the plan that show pruning and pushdown."""
    plan = plan_text(dataframe)
    line = next((l for l in plan.splitlines() if "FileScan" in l), "")
    for name in ["ReadSchema", "PartitionFilters", "PushedFilters"]:
        found = re.search(name + r": (\[.*?\]|struct<.*?>)(?:,|$)", line)
        print("    %-17s %s" % (name, found.group(1) if found else "(not in the plan)"))


def timed_scan(label, dataframe):
    result = measure(lambda: run_noop(dataframe))
    print("  %-46s read %7.1f MB | %5.1f seconds" % (label, result["input_mb"], result["seconds"]))
    return result


print("\n3a) COLUMN PRUNING (only the columns the query needs are read)")
all_columns = spark.read.parquet(PQ_SORTED)
timed_scan("all 11 columns", all_columns)
two_columns = spark.read.parquet(PQ_SORTED).select("store_id", "amount")
timed_scan("only store_id and amount", two_columns)
scan_line(two_columns)

print("\n3b) PREDICATE PUSHDOWN: where store_id = 'S010' (all columns selected)")
spark.conf.set("spark.sql.parquet.filterPushdown", "false")
timed_scan("pushdown OFF, data sorted by store", spark.read.parquet(PQ_SORTED).where(col("store_id") == "S010"))
spark.conf.set("spark.sql.parquet.filterPushdown", "true")
unsorted_query = spark.read.parquet(PQ_UNSORTED).where(col("store_id") == "S010")
timed_scan("pushdown ON,  data NOT sorted", unsorted_query)
sorted_query = spark.read.parquet(PQ_SORTED).where(col("store_id") == "S010")
timed_scan("pushdown ON,  data sorted by store", sorted_query)
scan_line(sorted_query)
print("  -> pushdown only skips data when the file statistics (min/max) can rule it out.")
print("     Sorting or clustering the data by the filter column is what makes it work.")

print("\n3c) PARTITION PRUNING: where order_month = '2026-11' (folders per month)")
by_month_all = spark.read.parquet(PQ_BY_MONTH)
timed_scan("whole table, all months", by_month_all)
one_month = spark.read.parquet(PQ_BY_MONTH).where(col("order_month") == "2026-11")
timed_scan("only the folder order_month=2026-11", one_month)
scan_line(one_month)
print("  -> PartitionFilters shows folders that are skipped without opening any file.")

print("\nDone. The Parquet copies are in output/parquet_demo/ (delete the folder when you are finished).")
spark.stop()
