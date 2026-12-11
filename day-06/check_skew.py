"""Show how skewed the order file is: rows per store and the share of the top 5 stores.

Run it from the day-06 folder (after generate_skewed_data.py):
  python3 check_skew.py
"""

import csv
import os
from collections import Counter

HERE = os.path.dirname(os.path.abspath(__file__))
path = os.path.join(HERE, "output", "orders_skewed.csv")

rows_per_store = Counter()
with open(path) as f:
    for row in csv.DictReader(f):
        rows_per_store[row["store_id"]] += 1

total = sum(rows_per_store.values())
print("total rows:", total, "| stores:", len(rows_per_store))
print()
print("top 10 stores by rows")
for store, count in rows_per_store.most_common(10):
    print("  %s  %8d  %5.2f%%" % (store, count, 100 * count / total))

top5 = sum(count for _, count in rows_per_store.most_common(5))
print()
print("top 5 stores hold %.2f%% of all rows" % (100 * top5 / total))
smallest = min(rows_per_store.values())
largest = max(rows_per_store.values())
print("biggest store has %.1f times the rows of the smallest store" % (largest / smallest))
