# Demo (2-5 minutes). Shows S010 in dim_store BEFORE and AFTER the change file, and a sale reported against the old region.
#   python3 demo/run_demo.py
# It uses its own database (retailco_dwh_demo), so your real warehouse is not touched.
import csv
import os
import subprocess
import sys
import tempfile

project = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
DEMO_DB = "retailco_dwh_demo"
data = os.path.join(project, "data")
store = "S010"


def show(title, sql):
    print("\n=== " + title)
    subprocess.run(["psql", "-X", "-d", DEMO_DB, "-c", sql])


def load(batch, directory):
    result = subprocess.run([sys.executable, os.path.join(project, "load", "run_load.py"), "--batch-id", batch,
                             "--target-db", DEMO_DB, "--data-dir", directory, "--source-db", os.getenv("SOURCE_DB", "retailco_database")], capture_output=True, text=True)
    if result.returncode != 0:
        print(result.stdout, result.stderr)
        sys.exit(1)


history = ("SELECT store_sk, manager, region, effective_from, effective_to, is_current FROM dim_store "
           "WHERE store_id = '%s' ORDER BY effective_from" % store)
sale = ("SELECT f.order_id, f.order_date, s.region, s.manager, f.amount_usd FROM fact_sales f JOIN dim_store s USING (store_sk) "
        "WHERE f.store_id = '%s' AND f.order_date IN ('2026-11-10', '2026-11-25') ORDER BY f.order_date, f.order_id LIMIT 4" % store)

subprocess.run(["dropdb", "--if-exists", DEMO_DB])

# Step 1: only the first (baseline) rows of the change files = "before the change file"
before_dir = tempfile.mkdtemp(prefix="dwh_demo_")
for name in ["store_master_changes.csv", "material_master_changes.csv", "inventory_snapshot.csv"]:
    rows = list(csv.reader(open(os.path.join(data, name))))
    keep = [rows[0]] + [r for r in rows[1:] if name == "inventory_snapshot.csv" or r[rows[0].index("effective_from")] == "2026-01-01"]
    csv.writer(open(os.path.join(before_dir, name), "w", newline="")).writerows(keep)
load("demo_before", before_dir)
show("BEFORE the change file: dim_store history of " + store + " (one row)", history)
show("BEFORE: a sale of " + store + " on 2026-11-10 and on 2026-11-25 (both show the same region)", sale)

# Step 2: the real change files
load("demo_after", data)
show("AFTER the change file: dim_store history of " + store + " (3 versions)", history)
show("AFTER: the same sales. 10 Nov is still reported against the OLD region, 25 Nov against the new one", sale)
show("Row counts after the first full load", "SELECT count(*) AS dim_store_rows, (SELECT count(*) FROM fact_sales) AS fact_rows FROM dim_store")
load("demo_after", data)
show("Row counts after loading the SAME batch again (same numbers, nothing duplicated)", "SELECT count(*) AS dim_store_rows, (SELECT count(*) FROM fact_sales) AS fact_rows FROM dim_store")
