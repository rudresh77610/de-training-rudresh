"""Make a small "day 3" India file that has a NEW column: promo_code.

  - 15,000 rows are old orders again (same order_id)  -> Silver MERGE will UPDATE them
  - 5,000 rows are new orders (new order_id)          -> Silver MERGE will INSERT them
  - promo_code is the LAST column (CSV is read by position, so a new column must be last)

Run:  python3 make_day3_data.py
Output: output/day3/india_all_data.csv
"""
import csv
import os
import random

import config

random.seed(7)
source = os.path.join(config.RAW_DIR, "india_all_data.csv")
target_dir = os.path.join(config.RAW_DIR, "day3")
os.makedirs(target_dir, exist_ok=True)
codes = ["WELCOME10", "FESTIVE20", "FREESHIP", ""]       # "" = no promo

with open(source, newline="") as src, open(os.path.join(target_dir, "india_all_data.csv"), "w", newline="") as out:
    reader = csv.reader(src)
    writer = csv.writer(out)
    header = next(reader)
    writer.writerow(header + ["promo_code"])
    for number, row in enumerate(reader):
        if number >= 20000:
            break
        if number >= 15000:
            row[0] = "N" + row[0][1:]                    # new order id, example O05000001 -> N05000001
        writer.writerow(row + [random.choice(codes)])

print("written:", os.path.join(target_dir, "india_all_data.csv"))
