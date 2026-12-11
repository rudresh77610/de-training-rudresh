"""Fix SKEW on a store join: show the straggler task, then fix it with AQE skew handling and with salting.

The join: orders (5 hot stores hold 60% of the rows) JOIN store_targets on store_id.
  store_targets = one row per store per month (100 stores x 3 months). It is small, but we switch
  automatic broadcast OFF here to force a sort-merge join. That is the join where skew hurts.
  (In real life, a small right side should simply be BROADCAST, see broadcast_join_demo.py.
   AQE skew handling and salting matter when BOTH sides are too big to broadcast.)

Three runs of the SAME join:
  A) plain sort-merge join                -> the straggler: one task gets far more rows than the others
  B) AQE skew join                        -> Spark splits the huge partitions at run time
  C) salting                              -> we split the hot keys ourselves: store_id + a random salt 0..7

After each run it reads the task numbers from Spark's web API and prints:
  the slowest task, the median task, their ratio, and the shuffle read of the biggest task.

Run it from the day-06 folder (venv active). It needs only Spark, no MinIO:
  source ../day-05/venv/bin/activate
  python3 generate_skewed_data.py            # once (a bigger file shows the straggler better:
                                             #   python3 generate_skewed_data.py 10000000)
  python3 skew_join_fix.py
  python3 skew_join_fix.py --pause           # waits for Enter after each run, so you can look at the Spark UI

TO SEE THE STRAGGLER IN THE SPARK UI (http://localhost:4040, while the script is running):
  1. Open the Stages tab and click the stage that has the shuffle read (the join stage).
  2. Summary Metrics: compare Median and Max for "Duration" and "Shuffle Read Size / Records".
     In run A the Max is many times the Median. That is the straggler.
  3. Event Timeline: one long bar at the end while the other tasks are short.
  4. In the task table, sort by Duration (click the header) and look at the top row.
"""
import json
import os
import sys
import time
import urllib.request

os.environ.setdefault("PIPELINE_STORAGE", "local")        # no MinIO needed

HERE = os.path.dirname(os.path.abspath(__file__))
DAY05 = os.path.join(HERE, "..", "day-05")
sys.path.insert(0, DAY05)

from pyspark import StorageLevel
from pyspark.sql import functions as F
from pyspark.sql.functions import col

from spark_session import get_spark

pause = "--pause" in sys.argv
SALTS = 8                                                  # a hot store is split into 8 pieces

spark = get_spark("skew_join_fix")
API = spark.sparkContext.uiWebUrl + "/api/v1/applications/" + spark.sparkContext.applicationId


def get_json(path):
    with urllib.request.urlopen(API + path, timeout=30) as response:
        return json.loads(response.read().decode())


# ------------------------------------------------------------------
# Data. The orders are kept in memory, so reading the CSV is not part of the comparison.
# ------------------------------------------------------------------
orders = (spark.read.option("header", True).csv(os.path.join(HERE, "output", "orders_skewed.csv"))
               .withColumn("amount", F.round(col("quantity").cast("int") * col("item_price").cast("double"), 2))
               .withColumn("order_month", F.date_format(col("order_date"), "yyyy-MM"))
               .persist(StorageLevel.MEMORY_AND_DISK))
print("orders:", orders.count(), "rows")

stores = spark.read.option("header", True).csv(os.path.join(HERE, "output", "store.csv"))
months = ["2026-09", "2026-10", "2026-11"]
targets = (stores.select("store_id", "region")
                 .withColumn("target_month", F.explode(F.array(*[F.lit(m) for m in months])))
                 .withColumn("monthly_target", F.lit(100000.0)))
print("store_targets:", targets.count(), "rows")

# make sure Spark does not broadcast, so the join is a sort-merge join with a shuffle
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
spark.conf.set("spark.sql.shuffle.partitions", "16")


def set_aqe(on):
    spark.conf.set("spark.sql.adaptive.enabled", "true" if on else "false")
    spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true" if on else "false")
    if on:
        # DEMO SETTINGS. With the defaults (256 MB, factor 5) AQE would not act on a file this small.
        spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionFactor", "2")
        spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "1m")
        spark.conf.set("spark.sql.adaptive.advisoryPartitionSize", "1m")


# ------------------------------------------------------------------
# The three versions of the join
# ------------------------------------------------------------------
def plain_join():
    return (orders.join(targets, "store_id")
                  .where(col("order_month") == col("target_month")))


def salted_join():
    salted_orders = orders.withColumn("salt", (F.rand(7) * SALTS).cast("int"))
    salted_targets = targets.withColumn("salt", F.explode(F.array(*[F.lit(i) for i in range(SALTS)])))
    return (salted_orders.join(salted_targets, ["store_id", "salt"])
                         .where(col("order_month") == col("target_month")))


def stage_keys():
    return {(s["stageId"], s["attemptId"]) for s in get_json("/stages")}


def straggler_numbers(old_keys):
    """Of the stages this run added, take the one with the slowest task. Return its task numbers."""
    best = None
    for stage in get_json("/stages"):
        key = (stage["stageId"], stage["attemptId"])
        if key in old_keys or stage["status"] != "COMPLETE" or stage["numTasks"] < 2:
            continue
        try:
            summary = get_json("/stages/%d/%d/taskSummary?quantiles=0.5,1.0" % key)
        except Exception:
            continue
        median_ms, max_ms = summary["duration"]                      # [median, slowest] in milliseconds
        read_median, read_max = summary.get("shuffleReadMetrics", {}).get("readBytes", [0, 0])
        if best is None or max_ms > best["max_s"] * 1000:
            best = {"stage": stage["stageId"], "tasks": stage["numTasks"],
                    "median_s": median_ms / 1000, "max_s": max_ms / 1000,
                    "read_median_mb": read_median / 1024 / 1024, "read_max_mb": read_max / 1024 / 1024}
    return best


results = []


def run(label, make_join, aqe):
    set_aqe(aqe)
    old_keys = stage_keys()
    started = time.perf_counter()
    answer = make_join().agg(F.count("*").alias("rows"), F.round(F.sum("amount"), 2).alias("total")).collect()[0]
    seconds = time.perf_counter() - started
    numbers = straggler_numbers(old_keys)

    print("\n" + "=" * 72)
    print(label)
    print("=" * 72)
    print("  result       : %d rows, total amount %s" % (answer["rows"], answer["total"]))
    print("  time         : %.1f seconds" % seconds)
    if numbers:
        ratio = numbers["max_s"] / numbers["median_s"] if numbers["median_s"] > 0 else 0
        print("  slowest stage: stage %d, %d tasks" % (numbers["stage"], numbers["tasks"]))
        print("  task time    : median %.2f s | slowest %.2f s | slowest is %.1f x the median"
              % (numbers["median_s"], numbers["max_s"], ratio))
        print("  shuffle read : median task %.1f MB | biggest task %.1f MB"
              % (numbers["read_median_mb"], numbers["read_max_mb"]))
    else:
        print("  (could not read the task numbers from the Spark web API)")
    results.append((label, answer["rows"], answer["total"], seconds, numbers))
    if pause:
        input("  Look at the Spark UI now (http://localhost:4040). Press Enter to go on ... ")


run("A) PLAIN sort-merge join (the straggler)", plain_join, aqe=False)
run("B) AQE skew join", plain_join, aqe=True)
run("C) SALTING (8 salts)", salted_join, aqe=False)

# ------------------------------------------------------------------
# Compare
# ------------------------------------------------------------------
print("\n" + "=" * 72)
print("COMPARE")
print("=" * 72)
print("%-34s %8s %10s %10s %8s" % ("run", "seconds", "median s", "slowest s", "ratio"))
for label, rows, total, seconds, n in results:
    if n:
        ratio = n["max_s"] / n["median_s"] if n["median_s"] > 0 else 0
        print("%-34s %8.1f %10.2f %10.2f %7.1fx" % (label[:34], seconds, n["median_s"], n["max_s"], ratio))
    else:
        print("%-34s %8.1f %10s %10s %8s" % (label[:34], seconds, "-", "-", "-"))
same = len({(rows, total) for _, rows, total, _, _ in results}) == 1
print("\nAll three runs give the same rows and total:", "YES" if same else "NO !")
print("\nHow to read it: a smaller 'ratio' means the work is shared more evenly between tasks.")
print("A smaller 'slowest s' means the straggler is gone. Total time may not change much on a small file.")

spark.stop()
