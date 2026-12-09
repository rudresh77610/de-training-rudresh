# Adds stock rows to inventory_snapshot.csv: the stock of every item in every store for every day.
# Only the dates that are NOT in the file yet are added. Dates already in the file are skipped.
# (fixed formulas, no random numbers: the same date always gives the same rows)
#   python3 data/make_inventory.py                      uses 2026-11-06 to 2026-12-08
#   python3 data/make_inventory.py 2026-11-06 2026-12-31   other dates (give both)
# About 1 stock row in 13 is zero, so the "out of stock" count has something to show.

import csv
import os
import sys
from datetime import date, datetime, timedelta

here = os.path.dirname(os.path.abspath(__file__))
file_path = os.path.join(here, "inventory_snapshot.csv")
start = date.fromisoformat(sys.argv[1]) if len(sys.argv) > 2 else date(2026, 11, 6)
end = date.fromisoformat(sys.argv[2]) if len(sys.argv) > 2 else date(2026, 12, 8)
FIRST_DAY = date(2026, 11, 6)      # day 0 of the formula. It never changes, so a date always gives the same stock


# Change log: one line is added to data_change_log.txt every time this script changes the file.
def write_log(file_name, note):
    with open(os.path.join(here, "data_change_log.txt"), "a") as log_file:
        log_file.write(datetime.now().strftime("%Y-%m-%d %H:%M:%S") + " | " + file_name + " | " + note + "\n")


# 1. which dates are already in the file?
dates_in_file = set()
file_exists = os.path.exists(file_path)
if file_exists:
    with open(file_path, newline="") as f:
        for row in csv.DictReader(f):
            dates_in_file.add(row["snapshot_date"])

# 2. add the missing dates (append mode: the old rows stay as they are)
row_count = 0
days_added = 0
with open(file_path, "a" if file_exists else "w", newline="") as f:
    writer = csv.writer(f)
    if not file_exists:
        writer.writerow(["snapshot_date", "store_id", "item_id", "on_hand_qty"])
    day = start
    while day <= end:
        if day.isoformat() not in dates_in_file:
            day_no = (day - FIRST_DAY).days
            for store in range(1, 101):
                for item in range(1, 23):
                    if (store * 3 + item * 5 + day_no * 7) % 13 == 0:
                        stock = 0
                    else:
                        stock = 5 + (store * 7 + item * 13 + day_no * 5) % 60
                    writer.writerow([day.isoformat(), "S" + str(store).zfill(3), "I" + str(item).zfill(3), stock])
                    row_count = row_count + 1
            days_added = days_added + 1
        day = day + timedelta(days=1)

if row_count > 0:
    write_log("inventory_snapshot.csv", "added " + str(row_count) + " rows for " + str(days_added) + " new day(s), dates " + start.isoformat() + " to " + end.isoformat())
    print("added", row_count, "rows for", days_added, "new day(s)")
else:
    print("nothing to add: every date from", start.isoformat(), "to", end.isoformat(), "is already in the file")
