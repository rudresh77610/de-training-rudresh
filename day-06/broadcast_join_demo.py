"""Join the big order table with the small store and product masters: plain join vs BROADCAST join.

It uses the real Silver tables from the lake:
  big side   : Silver order_lines (about 10.5 million lines)
  small sides: Silver dim_store and dim_product

What you will see:
  A) join WITHOUT broadcast  -> the plan has SortMergeJoin and Exchange (shuffle) on BOTH sides
  B) join WITH broadcast()   -> the plan has BroadcastHashJoin and BroadcastExchange (small table is copied)
For each one it prints the plan (explain), the number of shuffles, and the time.

Run it from the day-06 folder (venv active, MinIO running, Silver already built):
  source ../day-05/venv/bin/activate
  python3 broadcast_join_demo.py

THE FIX for day-05/silver/silver_orders.py (not applied, day-05 is unchanged). Step 5 of that file
joins products, stores, countries and customers. To force a broadcast, wrap each small table:
  from pyspark.sql.functions import broadcast
  lines = (lines.join(broadcast(products), "item_id", "left")
                .join(broadcast(stores), "store_id", "left")
                .join(broadcast(countries), "country_code", "left")
                .join(broadcast(customers), "customer_id", "left"))
"""
import io
import os
import sys
import time
from contextlib import redirect_stdout

HERE = os.path.dirname(os.path.abspath(__file__))
DAY05 = os.path.join(HERE, "..", "day-05")
sys.path.insert(0, DAY05)
os.chdir(DAY05)

from pyspark.sql import functions as F
from pyspark.sql.functions import broadcast

import config
from spark_session import get_spark

spark = get_spark("broadcast_join_demo")

# Switch off the things that would hide the difference:
spark.conf.set("spark.sql.adaptive.enabled", "false")                # AQE can change the join at run time
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")         # no automatic broadcast

# ------------------------------------------------------------------
# The three tables (only the columns the join needs)
# ------------------------------------------------------------------
orders = (spark.read.format("delta").load(config.SILVER + "/order_lines")
               .select("order_id", "item_id", "store_id", "quantity", "item_price"))
stores = (spark.read.format("delta").load(config.SILVER + "/dim_store")
               .select("store_id", "store_name", "region"))
products = (spark.read.format("delta").load(config.SILVER + "/dim_product")
                 .select("item_id", "description", "item_category"))

print("orders :", orders.count(), "rows (big)")
print("stores :", stores.count(), "rows (small)")
print("products:", products.count(), "rows (small)")


def plan_text(dataframe):
    """explain() prints the plan. We catch the text so we can count things in it."""
    buffer = io.StringIO()
    with redirect_stdout(buffer):
        dataframe.explain()
    return buffer.getvalue()


def run(label, joined):
    plan = plan_text(joined)
    print("\n" + "=" * 70)
    print(label)
    print("=" * 70)
    print(plan)
    print("  join types       : SortMergeJoin x%d | BroadcastHashJoin x%d" %
          (plan.count("SortMergeJoin"), plan.count("BroadcastHashJoin")))
    print("  shuffles         : Exchange hashpartitioning x%d" % plan.count("Exchange hashpartitioning"))
    print("  broadcasts       : BroadcastExchange x%d" % plan.count("BroadcastExchange"))

    started = time.perf_counter()
    total = joined.agg(F.round(F.sum(F.col("quantity") * F.col("item_price")), 2)).collect()[0][0]
    seconds = time.perf_counter() - started
    print("  result           : total amount %s in %.1f seconds" % (total, seconds))
    return total, seconds


# A) normal join: both sides are shuffled by the join key
plain = orders.join(stores, "store_id", "left").join(products, "item_id", "left")
total_a, seconds_a = run("A) JOIN WITHOUT BROADCAST", plain)

# B) broadcast join: the small tables are copied to every task, the big table is not shuffled
broadcasted = (orders.join(broadcast(stores), "store_id", "left")
                     .join(broadcast(products), "item_id", "left"))
total_b, seconds_b = run("B) JOIN WITH broadcast()", broadcasted)

print("\nSAME RESULT:", "YES" if total_a == total_b else "NO !")
print("time A: %.1f s | time B: %.1f s" % (seconds_a, seconds_b))
print("\nNote: with the default settings Spark already broadcasts tables under 10 MB when it knows their size.")
print("broadcast() makes it certain, even when the size estimate is wrong.")
print("The same Spark UI (http://localhost:4040, SQL tab) shows the two plans as pictures.")

spark.stop()
