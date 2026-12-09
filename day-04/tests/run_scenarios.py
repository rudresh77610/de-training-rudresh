# Scenario test: small planted data with KNOWN answers, run on two throw-away databases
# (dwh_test_source and dwh_test_target). Your real databases are not touched.
#   python3 tests/run_scenarios.py
# After every batch the ten SQL checks of tests/sql are run too.

import csv
import os
import subprocess
import sys
import tempfile

here = os.path.dirname(os.path.abspath(__file__))
project = os.path.abspath(os.path.join(here, ".."))
sys.path.insert(0, here)
from run_sql_checks import run_checks

SRC = "dwh_test_source"
TGT = "dwh_test_target"
failures = []


def psql(database, sql, file=None):
    command = ["psql", "-X", "-q", "-At", "-F", "|", "-v", "ON_ERROR_STOP=1", "-d", database]
    command = command + (["-f", file] if file else ["-c", sql])
    result = subprocess.run(command, capture_output=True, text=True)
    if result.returncode != 0:
        print(result.stderr)
        sys.exit(1)
    return [line for line in result.stdout.splitlines() if line != ""]


def one(database, sql):
    rows = psql(database, sql)
    return rows[0] if rows else None


def check(name, actual, expected):
    if str(actual) == str(expected):
        print("PASS", name)
    else:
        print("FAIL", name, "| expected:", expected, "| actual:", actual)
        failures.append(name)


def checks_pass(label):
    bad = run_checks(TGT, quiet=True)
    check("all 10 SQL checks hold " + label, bad, 0)


data_dir = tempfile.mkdtemp(prefix="dwh_scenario_")
store_rows = []
material_rows = []
inventory_rows = []


def write_files(bad_store_date=False):
    def write(name, header, rows):
        with open(os.path.join(data_dir, name), "w", newline="") as f:
            writer = csv.writer(f)
            writer.writerow(header)
            writer.writerows(rows)
    rows = [list(r) for r in store_rows]
    if bad_store_date:
        rows = rows + [["S9", "Store S9", "IN", "X", "North", "not-a-date", "2026-12-01 00:00:00"]]
    write("store_master_changes.csv", ["store_id", "store_name", "country_code", "manager", "region", "effective_from", "changed_at"], rows)
    write("material_master_changes.csv", ["item_id", "description", "item_type", "item_category", "list_price", "effective_from", "changed_at"], material_rows)
    write("inventory_snapshot.csv", ["snapshot_date", "store_id", "item_id", "on_hand_qty"], inventory_rows)


def load(batch):
    write_files()
    result = subprocess.run([sys.executable, os.path.join(project, "load", "run_load.py"), "--batch-id", batch,
                             "--source-db", SRC, "--target-db", TGT, "--data-dir", data_dir, "--clean-from-db"], capture_output=True, text=True)
    return result


def snapshot():
    return one(TGT, "SELECT (SELECT count(*) FROM fact_sales), (SELECT sum(amount_usd) FROM fact_sales), "
                    "(SELECT count(*) FROM dim_store), (SELECT count(*) FROM dim_product), (SELECT count(*) FROM dim_customer), "
                    "(SELECT max(updated_at) FROM fact_sales), (SELECT max(updated_at) FROM dim_store), "
                    "(SELECT max(updated_at) FROM dim_product), (SELECT max(updated_at) FROM dim_customer), "
                    "(SELECT count(*) FROM agg_sales_daily_store), (SELECT count(*) FROM agg_inventory_kpi)")


def sale(order_id, date, qty, country, store, item, price, run="run_20261101_100000", updated="2026-11-01 10:00:00"):
    psql(SRC, "INSERT INTO clean_sales VALUES ('%s','%s',%d,'%s','%s',NULL,'%s','Staple','Grocery',%s,'%s','%s')"
         % (order_id, date, qty, country, store, item, price, run, updated))


# ------------------------------------------------------------------ set up the databases
for db in [SRC, TGT]:
    subprocess.run(["psql", "-X", "-q", "-d", "postgres", "-c", "DROP DATABASE IF EXISTS " + db], capture_output=True)
    subprocess.run(["psql", "-X", "-q", "-d", "postgres", "-c", "CREATE DATABASE " + db], capture_output=True)
psql(SRC, None, file=os.path.join(here, "source_ddl.sql"))
psql(SRC, "INSERT INTO country_ref VALUES ('IN','INR','Asia/Kolkata'),('AE','AED','Asia/Dubai'),('SA','SAR','Asia/Riyadh')")
for currency, rate in [("INR", "0.01"), ("AED", "0.25"), ("SAR", "0.27")]:
    psql(SRC, "INSERT INTO currency_rates SELECT '%s', d::date, %s FROM generate_series('2026-11-01'::date, '2026-12-31'::date, '1 day') d" % (currency, rate))

# ------------------------------------------------------------------ batch 1: baseline, rules, dedupe
sale("ORD-IN-000001", "2026-11-05", 2, "IN", "SA1", "IT1", 10)
sale("ORD-IN-000001", "2026-11-05", 5, "IN", "SA1", "IT1", 10, "run_20261102_100000", "2026-11-02 10:00:00")   # newer copy of the same line
sale("ORD-IN-000002", "2026-11-25", 3, "IN", "SA1", "IT1", 10)
sale("ORD-AE-000003", "2026-11-06", 1, "AE", "SB1", "IT2", 20)
sale("ORD-IN-000004", "2026-11-12", 1, "India", "SA1", "IT1", 10)          # country written as India
sale("ORD-XX-000005", "2026-11-07", 1, "XX", "SA1", "IT1", 10)             # unknown country -> rejected
sale("ORD-IN-000006", "2026-11-08", 1, "IN", "SA1", "IT1", 10)             # API channel "fax" -> rejected
psql(SRC, "INSERT INTO orders (order_id, customer_id, order_date, item_id, status, updated_at, channel, run_id) VALUES "
          "('ORD-API-000002','C1','2026-11-25','IT1','placed','2026-11-25 10:00','web','r1'),"
          "('ORD-API-000003','C2','2026-11-06','IT2','placed','2026-11-06 10:00',NULL,'r1'),"
          "('ORD-API-000004','C9','2026-11-12','IT1','placed','2026-11-12 10:00','APP','r1'),"
          "('ORD-API-000006','C1','2026-11-08','IT1','placed','2026-11-08 10:00','fax','r1')")
psql(SRC, "INSERT INTO customers (customer_id, customer_name, country_code, city_name, signup_date, updated_at, run_id) VALUES "
          "('C1','Asha','IN','Pune','2026-10-01','2026-10-01 10:00','r1'),"
          "('C1','Asha','IN','Mumbai','2026-10-01','2026-11-01 10:00','r1'),"
          "('C2','Bilal','AE','Dubai','2026-10-02','2026-10-02 10:00','r1')")
store_rows += [("SA1", "Store SA1", "IN", "Anil", "North", "2026-01-01", "2026-01-01 08:00:00"),
               ("SB1", "Store SB1", "AE", "Omar", "Dubai", "2026-01-01", "2026-01-01 08:00:00")]
material_rows += [("IT1", "Rice", "Staple", "Grocery", "10.00", "2026-01-01", "2026-01-01 08:00:00"),
                  ("IT2", "Flour", "Staple", "Grocery", "20.00", "2026-01-01", "2026-01-01 08:00:00")]
inventory_rows += [("2026-11-10", "SA1", "IT1", 10), ("2026-11-10", "SA1", "IT2", 0),
                   ("2026-11-10", "SB1", "IT1", 4), ("2026-11-10", "SB1", "IT2", 6)]
result = load("b1")
check("batch 1 loads", result.returncode, 0)
if result.returncode != 0:
    print(result.stdout, result.stderr)
check("dedupe: newest copy of order line 1 wins (quantity 5), local 50.00, USD 0.50",
      one(TGT, "SELECT quantity, amount_local, amount_usd FROM fact_sales WHERE order_id='ORD-IN-000001'"), "5|50.00|0.50")
check("4 good order lines in the fact", one(TGT, "SELECT count(*) FROM fact_sales"), 4)
check("rejects: unknown country and unknown channel",
      psql(TGT, "SELECT reject_reason FROM stg_sales WHERE reject_reason IS NOT NULL ORDER BY 1"), ["UNMAPPED_CHANNEL", "UNMAPPED_COUNTRY"])
check("country mapping: India -> IN", one(TGT, "SELECT country_code FROM fact_sales WHERE order_id='ORD-IN-000004'"), "IN")
check("channel mapping (sorted by order id: AE-3 no channel, IN-1 no API order, IN-2 web, IN-4 APP)",
      psql(TGT, "SELECT channel FROM fact_sales ORDER BY order_id"), ["store", "store", "online", "online"])
check("AED sale: local 20.00, USD 5.00 (rate 0.25)", one(TGT, "SELECT amount_local, amount_usd, currency_code FROM fact_sales WHERE order_id='ORD-AE-000003'"), "20.00|5.00|AED")
check("customer Type 1: one row for C1 with the newest city", psql(TGT, "SELECT customer_id, city_name FROM dim_customer WHERE customer_id='C1'"), ["C1|Mumbai"])
check("customer without a customers row becomes an inferred placeholder", one(TGT, "SELECT is_inferred, customer_name FROM dim_customer WHERE customer_id='C9'"), "t|UNKNOWN")
check("sale without an API order points to the unknown customer (-1)", one(TGT, "SELECT customer_sk FROM fact_sales WHERE order_id='ORD-IN-000001'"), -1)
check("audit: batch id and source file filled", one(TGT, "SELECT batch_id, source_file FROM fact_sales WHERE order_id='ORD-IN-000001'"), "b1|stg_sales")
checks_pass("after batch 1")

# ------------------------------------------------------------------ batch 2: region change + two changes on one day
store_rows += [("SA1", "Store SA1", "IN", "Anil", "South", "2026-11-20", "2026-11-19 10:00:00"),
               ("SB1", "Store SB1", "AE", "Temp", "Dubai", "2026-11-22", "2026-11-22 09:00:00"),
               ("SB1", "Store SB1", "AE", "Final", "Dubai", "2026-11-22", "2026-11-22 17:30:00")]
check("batch 2 loads", load("b2").returncode, 0)
check("SA1 has 2 versions", one(TGT, "SELECT count(*) FROM dim_store WHERE store_id='SA1'"), 2)
check("sale of 5 Nov is reported against the OLD region (North)",
      one(TGT, "SELECT s.region FROM fact_sales f JOIN dim_store s USING (store_sk) WHERE f.order_id='ORD-IN-000001'"), "North")
check("sale of 25 Nov is reported against the NEW region (South)",
      one(TGT, "SELECT s.region FROM fact_sales f JOIN dim_store s USING (store_sk) WHERE f.order_id='ORD-IN-000002'"), "South")
check("two changes on the same day: the later one wins; 2 versions for SB1",
      one(TGT, "SELECT manager, (SELECT count(*) FROM dim_store WHERE store_id='SB1') FROM dim_store WHERE store_id='SB1' AND is_current"), "Final|2")
checks_pass("after batch 2")

# ------------------------------------------------------------------ batch 3: price change, description fix, new product
material_rows += [("IT1", "Rice", "Staple", "Grocery", "12.00", "2026-11-15", "2026-11-14 10:00:00"),
                  ("IT2", "Wheat Flour", "Staple", "Grocery", "20.00", "2026-11-10", "2026-11-10 10:00:00"),
                  ("IT3", "Salt", "Staple", "Grocery", "3.00", "2026-12-01", "2026-11-30 10:00:00")]
check("batch 3 loads", load("b3").returncode, 0)
check("price change = new version (IT1 has 2), description fix = no new version (IT2 has 1)",
      one(TGT, "SELECT (SELECT count(*) FROM dim_product WHERE item_id='IT1'), (SELECT count(*) FROM dim_product WHERE item_id='IT2')"), "2|1")
check("description fix (Type 1) is on the only IT2 version", one(TGT, "SELECT description FROM dim_product WHERE item_id='IT2'"), "Wheat Flour")
check("sale of 5 Nov sees list price 10.00, sale of 25 Nov sees 12.00",
      psql(TGT, "SELECT p.list_price FROM fact_sales f JOIN dim_product p USING (product_sk) WHERE f.order_id IN ('ORD-IN-000001','ORD-IN-000002') ORDER BY f.order_date"),
      ["10.00", "12.00"])
check("new product IT3 has its first version", one(TGT, "SELECT count(*), bool_and(is_current) FROM dim_product WHERE item_id='IT3'"), "1|t")
checks_pass("after batch 3")

# ------------------------------------------------------------------ batch 4: late sale, late dimensions (store and product), no FX rate
sale("ORD-IN-000007", "2026-11-06", 2, "IN", "SA1", "IT1", 10, "run_20261203_100000", "2026-12-03 10:00:00")     # late sale for a past day
sale("ORD-IN-000008", "2026-11-12", 1, "IN", "SA1", "IT1", 10, "run_20261203_100000", "2026-12-03 10:00:00")
sale("ORD-IN-000009", "2026-11-08", 1, "IN", "SNEW", "IT9", 5, "run_20261203_100000", "2026-12-03 10:00:00")     # store and item not known yet
sale("ORD-IN-000010", "2026-10-15", 1, "IN", "SA1", "IT1", 10, "run_20261203_100000", "2026-12-03 10:00:00")    # before the first rate
check("batch 4 loads", load("b4").returncode, 0)
check("late sale for 6 Nov is reported against the region of 6 Nov (North), not today's",
      one(TGT, "SELECT s.region FROM fact_sales f JOIN dim_store s USING (store_sk) WHERE f.order_id='ORD-IN-000007'"), "North")
check("daily aggregate of SA1 on 6 Nov was updated by the late sale", one(TGT, "SELECT orders, units FROM agg_sales_daily_store WHERE store_id='SA1' AND order_date='2026-11-06'"), "1|2")
check("late dimension: placeholder store SNEW (inferred, UNKNOWN, 1 current row)",
      one(TGT, "SELECT is_inferred, manager, is_current FROM dim_store WHERE store_id='SNEW'"), "t|UNKNOWN|t")
check("late dimension: placeholder product IT9 (inferred)", one(TGT, "SELECT is_inferred, description FROM dim_product WHERE item_id='IT9'"), "t|UNKNOWN")
check("the sale of the unknown store is in the fact and linked to the placeholder",
      one(TGT, "SELECT s.is_inferred FROM fact_sales f JOIN dim_store s USING (store_sk) WHERE f.order_id='ORD-IN-000009'"), "t")
check("no rate before 1 Nov: the sale is rejected with NO_FX_RATE, not loaded",
      one(TGT, "SELECT (SELECT reject_reason FROM stg_sales WHERE order_id='ORD-IN-000010'), (SELECT count(*) FROM fact_sales WHERE order_id='ORD-IN-000010')"), "NO_FX_RATE|0")
checks_pass("after batch 4")
placeholder_store_sk = one(TGT, "SELECT store_sk FROM dim_store WHERE store_id='SNEW'")
placeholder_product_sk = one(TGT, "SELECT product_sk FROM dim_product WHERE item_id='IT9'")
old_north_sk = one(TGT, "SELECT store_sk FROM dim_store WHERE store_id='SA1' AND effective_from='1900-01-01'")
check("before batch 5, the sale of 12 Nov points to the North version", one(TGT, "SELECT store_sk FROM fact_sales WHERE order_id='ORD-IN-000008'"), old_north_sk)

# ------------------------------------------------------------------ batch 5: the real store and product arrive + a late change in the middle
store_rows += [("SNEW", "Store SNEW", "IN", "New Manager", "West", "2026-12-01", "2026-12-01 08:00:00"),
               ("SA1", "Store SA1", "IN", "Anil", "East", "2026-11-10", "2026-12-06 09:00:00")]   # reported late for 10 Nov
material_rows += [("IT9", "Chips", "Snack", "Grocery", "5.00", "2026-12-01", "2026-12-01 08:00:00")]
check("batch 5 loads", load("b5").returncode, 0)
check("placeholder store was fixed IN PLACE: same key, real manager, not inferred, still one row",
      one(TGT, "SELECT store_sk = %s, manager, is_inferred, (SELECT count(*) FROM dim_store WHERE store_id='SNEW') FROM dim_store WHERE store_id='SNEW'" % placeholder_store_sk),
      "t|New Manager|f|1")
check("placeholder product was fixed in place", one(TGT, "SELECT product_sk = %s, description, is_inferred FROM dim_product WHERE item_id='IT9'" % placeholder_product_sk), "t|Chips|f")
check("the sale of the late store keeps its key", one(TGT, "SELECT store_sk FROM fact_sales WHERE order_id='ORD-IN-000009'"), placeholder_store_sk)
check("late change inside a period: SA1 now has 3 versions (North, East, South)",
      psql(TGT, "SELECT region FROM dim_store WHERE store_id='SA1' ORDER BY effective_from"), ["North", "East", "South"])
check("the sales of 12 Nov were RE-LINKED to the East version",
      psql(TGT, "SELECT s.region FROM fact_sales f JOIN dim_store s USING (store_sk) WHERE f.order_id IN ('ORD-IN-000004','ORD-IN-000008') ORDER BY f.order_id"), ["East", "East"])
check("sales of 5 Nov and 6 Nov still point to North",
      psql(TGT, "SELECT s.region FROM fact_sales f JOIN dim_store s USING (store_sk) WHERE f.order_id IN ('ORD-IN-000001','ORD-IN-000007') ORDER BY f.order_id"), ["North", "North"])
check("the aggregate of 12 Nov shows the East region", one(TGT, "SELECT region FROM agg_sales_daily_store WHERE store_id='SA1' AND order_date='2026-11-12'"), "East")
checks_pass("after batch 5")

# ------------------------------------------------------------------ batch 6: the same batch again
before = snapshot()
check("batch 5 run again loads", load("b5").returncode, 0)
check("re-running the same batch changes nothing (counts, totals and every updated_at are the same)", snapshot(), before)
check("batch log has one row per batch id", one(TGT, "SELECT count(*) FROM etl_batch_log WHERE batch_id = 'b5'"), 1)
checks_pass("after the re-run")

# ------------------------------------------------------------------ batch 7: customer changes, late customer
psql(SRC, "INSERT INTO customers (customer_id, customer_name, country_code, city_name, signup_date, updated_at, run_id) VALUES "
          "('C1','Asha','IN','Delhi','2026-10-01','2026-12-01 10:00','r2'),('C9','Ravi','IN','Chennai','2026-10-05','2026-10-05 10:00','r2')")
c9_sk = one(TGT, "SELECT customer_sk FROM dim_customer WHERE customer_id='C9'")
check("batch 7 loads", load("b7").returncode, 0)
check("Type 1: C1 is still ONE row and has the newest city", one(TGT, "SELECT count(*), max(city_name) FROM dim_customer WHERE customer_id='C1'"), "1|Delhi")
check("late customer C9 fixed in place (same key, name Ravi, not inferred)", one(TGT, "SELECT customer_sk = %s, customer_name, is_inferred FROM dim_customer WHERE customer_id='C9'" % c9_sk), "t|Ravi|f")
checks_pass("after batch 7")

# ------------------------------------------------------------------ inventory KPI (values worked out by hand)
# SA1 on 10 Nov: stock 10 + 0, one item out of stock. Units sold 3 Nov to 9 Nov: 5 (order 1) + 2 (order 7) = 7, average 1.0, cover 10.0 days
# SB1 on 10 Nov: stock 4 + 6 = 10, no item out of stock. Units: 1 on 6 Nov, average 1/7, cover 70.0 days
check("inventory KPI SA1", one(TGT, "SELECT items_tracked, total_on_hand, out_of_stock_items, avg_daily_units_7d, stock_cover_days FROM agg_inventory_kpi WHERE store_id='SA1'"), "2|10|1|1.00|10.0")
check("inventory KPI SB1", one(TGT, "SELECT items_tracked, total_on_hand, out_of_stock_items, avg_daily_units_7d, stock_cover_days FROM agg_inventory_kpi WHERE store_id='SB1'"), "2|10|0|0.14|70.0")

# ------------------------------------------------------------------ batch 9: a failing load is rolled back completely
before = snapshot()
write_files(bad_store_date=True)
result = subprocess.run([sys.executable, os.path.join(project, "load", "run_load.py"), "--batch-id", "b9_bad",
                         "--source-db", SRC, "--target-db", TGT, "--data-dir", data_dir, "--clean-from-db"], capture_output=True, text=True)
check("a broken change file makes the load fail", result.returncode, 1)
check("nothing changed in the warehouse after the failed load (full rollback)", snapshot(), before)
check("the failed batch is recorded in etl_batch_log", one(TGT, "SELECT status FROM etl_batch_log WHERE batch_id = 'b9_bad'"), "failed")
check("a good batch after the failure loads", load("b9_good").returncode, 0)
checks_pass("at the end")

for db in [SRC, TGT]:
    subprocess.run(["psql", "-X", "-q", "-d", "postgres", "-c", "DROP DATABASE IF EXISTS " + db], capture_output=True)
print("")
if failures:
    print(len(failures), "scenario check(s) FAILED")
    sys.exit(1)
print("All scenario checks passed.")
