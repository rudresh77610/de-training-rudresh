"""Make a SKEWED order file for practising data skew in Spark.

Rule: 5 store IDs (the "hot" stores) hold exactly 60% of all rows.
The other 95 stores share the remaining 40%.

Files made in the output folder:
  orders_skewed.csv   one row per order (default 2,000,000 rows)
  store.csv           one row per store (small table, good for a broadcast join)

Run it from the day-06 folder:
  python3 generate_skewed_data.py                 # 2,000,000 rows
  python3 generate_skewed_data.py 500000          # a smaller file
"""
import csv
import os
import random
import sys
from datetime import date, timedelta

ROWS = int(sys.argv[1]) if len(sys.argv) > 1 else 2_000_000
HOT_STORES = ["S010", "S020", "S030", "S040", "S050"]   # these 5 hold 60% of the rows
HOT_SHARE = 0.60
ALL_STORES = ["S%03d" % n for n in range(1, 101)]       # S001 ... S100
OTHER_STORES = [s for s in ALL_STORES if s not in HOT_STORES]

random.seed(42)                                         # same data every time

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "output")
os.makedirs(OUT, exist_ok=True)

# ------------------------------------------------------------------
# Step 1: decide the store for every row (exact 60% / 40%)
# ------------------------------------------------------------------
hot_rows = int(ROWS * HOT_SHARE)
other_rows = ROWS - hot_rows

stores = []
for i in range(hot_rows):
    stores.append(HOT_STORES[i % 5])                    # hot rows go round the 5 hot stores
for i in range(other_rows):
    stores.append(OTHER_STORES[i % 95])                 # other rows go round the 95 other stores
random.shuffle(stores)                                  # mix them, so the file is not in order

# ------------------------------------------------------------------
# Step 2: write the orders
# ------------------------------------------------------------------
ITEM_PRICES = {"I%03d" % n: round(random.uniform(1, 40), 2) for n in range(1, 29)}   # 28 items
ITEMS = list(ITEM_PRICES)
START = date(2026, 9, 1)
DAYS = 91                                               # 1 Sep to 30 Nov 2026

orders_path = os.path.join(OUT, "orders_skewed.csv")
with open(orders_path, "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(["order_id", "order_date", "store_id", "customer_id", "item_id", "quantity", "item_price"])
    for n, store in enumerate(stores, start=1):
        item = random.choice(ITEMS)
        w.writerow([
            "ORD-%08d" % n,
            (START + timedelta(days=random.randrange(DAYS))).isoformat(),
            store,
            "C%05d" % random.randint(1, 5000),
            item,
            random.randint(1, 10),
            ITEM_PRICES[item],
        ])

# ------------------------------------------------------------------
# Step 3: write the small store table
# ------------------------------------------------------------------
COUNTRIES = ["IN", "AE", "SA"]
REGIONS = ["North", "South", "East", "West"]
store_path = os.path.join(OUT, "store.csv")
with open(store_path, "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(["store_id", "store_name", "country_code", "region"])
    for n, store in enumerate(ALL_STORES):
        w.writerow([store, "Store " + store, COUNTRIES[n % 3], REGIONS[n % 4]])

print("rows written     :", ROWS)
print("hot stores       :", HOT_STORES, "-> %d rows (%.0f%%)" % (hot_rows, HOT_SHARE * 100))
print("other 95 stores  : %d rows" % other_rows)
print("files            :", orders_path)
print("                  ", store_path)
