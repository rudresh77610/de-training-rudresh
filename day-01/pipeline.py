# Runs all the layers for one date:
#   python -m pipeline --date 2026-11-24
# Run it from inside the project folder.
#
# The layer files are NOT changed. Each layer normally works on every file it finds.
# Here, for each layer, we hide the sales files of the other dates while it runs,
# so the layer only sees the files of the date we asked for.

import argparse
import os
import runpy
import sys
from datetime import datetime

day_folder = os.path.dirname(os.path.abspath(__file__))

# the layers, in the order they run
layers = [
    ("ingest", os.path.join("ingest", "ingest.py")),
    ("validate", os.path.join("validate", "validate.py")),
    ("transform", os.path.join("transform", "transform.py")),
    ("analytics", os.path.join("analytics", "analytics.py")),
]

# names that carry a date: sales_orders_20261124.csv and the folder dt=20261124
dated_prefixes = ["sales_orders_", "dt="]

real_listdir = os.listdir    # keep the real function, we put it back after every layer


def make_listdir(date_text):
    def listdir_for_one_date(path="."):
        names = real_listdir(path)
        keep = []
        for name in names:
            hide = False
            for prefix in dated_prefixes:
                if name.startswith(prefix) and date_text not in name:
                    hide = True       # a sales file of another date
            if not hide:
                keep.append(name)
        return keep
    return listdir_for_one_date


# ---- 1. Read the date ----
parser = argparse.ArgumentParser()
parser.add_argument("--date", required=True, help="the date to run, like 2026-11-24")
args = parser.parse_args()

try:
    date_text = datetime.strptime(args.date, "%Y-%m-%d").strftime("%Y%m%d")
except ValueError:
    print("The date must look like 2026-11-24. You gave:", args.date)
    sys.exit(1)

# ---- 2. Is there any source file for this date? ----
data_folder = os.path.join(day_folder, "data")
found = []
for name in real_listdir(data_folder):
    if name.startswith("sales_orders_") and date_text in name:
        found.append(name)
if len(found) == 0:
    print("No sales file found for", args.date, "in the data folder. Nothing was run.")
    sys.exit(1)

print("Running all layers for", args.date, "| files found:", ", ".join(found))

# ---- 3. Run the layers one by one ----
os.listdir = make_listdir(date_text)
try:
    for layer_name, script in layers:
        print("")
        print("---- Layer:", layer_name, "----")
        try:
            runpy.run_path(os.path.join(day_folder, script), run_name="__main__")
        except (Exception, SystemExit) as error:
            print("")
            print("The", layer_name, "layer stopped:", type(error).__name__, error)
            print("The layers after it were NOT run. Check that layer's log, fix, and run again.")
            sys.exit(1)
finally:
    os.listdir = real_listdir

print("")
print("All layers finished for", args.date)
