# Checks the Day 3 query files on PostgreSQL with a SMALL planted dataset whose answers are known.
#   python3 tests/run_checks.py
# It creates two throw-away schemas (qa and qa1) inside retailco_database, runs the real query files
# against them (the schema is chosen with search_path, the query files are not changed), compares the
# results with the expected values, and drops the schemas again. The real tables are not touched.
# It needs the psql command and the database made by setup/load_postgres.py.

import os
import subprocess
import sys

here = os.path.dirname(os.path.abspath(__file__))
project = os.path.abspath(os.path.join(here, ".."))
DB = os.getenv("TARGET_DB", "retailco_database")
failures = []


def psql(sql, schema=None):
    env = dict(os.environ)
    if schema:
        env["PGOPTIONS"] = "-c search_path=" + schema
    result = subprocess.run(["psql", "-X", "-q", "-At", "-F", "|", "-v", "ON_ERROR_STOP=1", "-d", DB, "-c", sql],
                            capture_output=True, text=True, env=env)
    if result.returncode != 0:
        print(result.stderr)
        sys.exit(1)
    return [line for line in result.stdout.splitlines() if line != ""]


def run_file(path, schema):
    # runs a whole .sql file (comments removed, split on ;) and returns the rows of each statement
    text = open(path).read()
    text = "\n".join(line for line in text.splitlines() if not line.strip().startswith("--"))
    outputs = []
    for statement in [s.strip() for s in text.split(";") if s.strip() != ""]:
        outputs.append(psql(statement, schema))
    return outputs


def create_view(name, schema):
    text = open(os.path.join(project, "views", name + ".sql")).read()
    psql(text.strip().rstrip(";"), schema)


def check(name, actual, expected):
    if actual == expected:
        print("PASS", name)
    else:
        print("FAIL", name)
        print("   expected:", expected)
        print("   actual  :", actual)
        failures.append(name)


for schema in ["qa", "qa1"]:
    psql("DROP SCHEMA IF EXISTS " + schema + " CASCADE")
    psql("CREATE SCHEMA " + schema)

# ---------------------------------------------------------------- schema qa: no duplicates
for ddl in ["country_ref", "currency_rates", "clean_sales", "api_tables"]:
    sql = open(os.path.join(project, "ddl", ddl + ".sql")).read()
    psql(sql, "qa")
psql(open(os.path.join(project, "ddl", "clean_sales.sql")).read(), "qa1")

psql("""INSERT INTO country_ref VALUES ('IN','INR','Asia/Kolkata'), ('AE','AED','Asia/Dubai'), ('SA','SAR','Asia/Riyadh')""", "qa")
# INR 0.01 every day, AED 0.25 up to 6 Dec and 0.30 on 7 Dec, and NO AED rate on 8 Dec (the 7 Dec rate must be used)
psql("""INSERT INTO currency_rates
        SELECT d::date, 'INR', 0.01 FROM generate_series('2026-10-01'::date, '2026-12-31'::date, '1 day') d""", "qa")
psql("""INSERT INTO currency_rates
        SELECT d::date, 'AED', 0.25 FROM generate_series('2026-10-01'::date, '2026-12-06'::date, '1 day') d""", "qa")
psql("""INSERT INTO currency_rates VALUES ('2026-12-07', 'AED', 0.30)""", "qa")
psql("""INSERT INTO clean_sales (order_id, order_date, quantity, country_code, store_id, item_id, item_price, run_id, updated_at) VALUES
  ('ORD-IN-1', '2026-10-30', 2, 'IN', 'S1', 'I1', 10,  'run_20261101_100000', '2026-11-01 10:00:00'),
  ('ORD-IN-2', '2026-11-05', 1, 'IN', 'S1', 'I2', 100, 'run_20261101_100000', '2026-11-01 10:00:00'),
  ('ORD-AE-3', '2026-11-06', 1, 'AE', 'S2', 'I1', 20,  'run_20261101_100000', '2026-11-01 10:00:00'),
  ('ORD-AE-4', '2026-12-07', 5, 'AE', 'S2', 'I2', 10,  'run_20261101_100000', '2026-11-01 10:00:00'),
  ('ORD-AE-5', '2026-12-08', 1, 'AE', 'S2', 'I1', 10,  'run_20261101_100000', '2026-11-01 10:00:00'),
  ('ORD-IN-6', '2026-12-08', 1, 'IN', 'S1', 'I1', 100, 'run_20261101_100000', '2026-11-01 10:00:00'),
  ('ORD-IN-7', '2026-12-02', 1, 'IN', 'S3', 'I1', 100, 'run_20261101_100000', '2026-11-01 10:00:00')""", "qa")
create_view("v_daily_rates", "qa")
create_view("v_sales_usd", "qa")
create_view("vw_daily_sales_kpi", "qa")
create_view("vw_top_products", "qa")

# currency: the AED sale on 8 Dec has no rate of its own and takes the one of 7 Dec (0.30): 10 AED = 3.00 USD
check("v_sales_usd uses the latest earlier rate when a day has none",
      psql("SELECT amount_usd FROM v_sales_usd WHERE order_id = 'ORD-AE-5'", "qa"), ["3.00"])

q5 = run_file(os.path.join(project, "day-03", "sql", "q5_mom_revenue_growth_usd.sql"), "qa")[0]
check("q5 month-over-month growth in USD", [r.split("|")[0] + "|" + r.split("|")[1] + "|" + r.split("|")[2] + "|" + r.split("|")[5] for r in q5],
      ["AE|2026-11-01|5.00|", "AE|2026-12-01|18.00|260.00",
       "IN|2026-10-01|0.20|", "IN|2026-11-01|1.00|400.00", "IN|2026-12-01|2.00|100.00"])

# as of 2026-12-07 19:00 UTC it is already 8 Dec in India (00:30) but still 7 Dec in the UAE (23:00)
q6 = run_file(os.path.join(project, "day-03", "sql", "q6_wtd_mtd_ytd_by_store.sql"), "qa")[0]
# the default date in the file is 12:00 UTC (7 Dec in every country): the 8 Dec sales are not counted yet
check("q6 default date: the 8 Dec sales are after the as-of date",
      sorted(q6), ["S1|IN|2026-12-07|0.00|0.00|1.20", "S2|AE|2026-12-07|15.00|15.00|20.00", "S3|IN|2026-12-07|0.00|1.00|1.00"])
# the same file with a moment that is 8 Dec in India but 7 Dec in the UAE
sql6 = open(os.path.join(project, "day-03", "sql", "q6_wtd_mtd_ytd_by_store.sql")).read().replace("2026-12-07 12:00:00", "2026-12-07 19:00:00")
text6 = "\n".join(line for line in sql6.splitlines() if not line.strip().startswith("--")).strip().rstrip(";")
check("q6 time zones: India is on 8 Dec, UAE still on 7 Dec",
      sorted(psql(text6, "qa")),
      ["S1|IN|2026-12-08|1.00|1.00|2.20", "S2|AE|2026-12-07|15.00|15.00|20.00", "S3|IN|2026-12-08|0.00|1.00|1.00"])

q7 = run_file(os.path.join(project, "day-03", "sql", "q7_running_total_moving_avg.sql"), "qa")[0]
check("q7 calendar has a row for every day (2026-10-30 to 2026-12-08 = 40 days)", [str(len(q7))], ["40"])
check("q7 first day: window of 1 day", q7[0], "2026-10-30|0.20|0.20|0.20|1")
check("q7 last day: running total 26.20, 7-day average of 2.86", q7[-1], "2026-12-08|4.00|26.20|2.86|7")

q3 = run_file(os.path.join(project, "day-03", "sql", "q3_top_products_per_country_month.sql"), "qa")[0]
india_dec = [r.split("|") for r in q3 if r.startswith("IN|2026-12-01")]
check("q3 top products: IN December has one item, I1, with revenue 200", [india_dec[0][3] + "|" + india_dec[0][7], str(len(india_dec))], ["I1|200.00", "1"])
check("q3 AE December ranks I2 (50) before I1 (10)", [r.split("|")[2] + r.split("|")[3] for r in q3 if r.startswith("AE|2026-12-01")], ["1I2", "2I1"])
check("view vw_top_products gives the same rows as q3",
      psql("SELECT country_code, month_start, rank_in_month, item_id FROM vw_top_products ORDER BY 1, 2, 3", "qa"),
      ["|".join(row.split("|")[:4]) for row in q3])

kpi = psql("SELECT order_date, orders, revenue_usd, running_revenue_usd FROM vw_daily_sales_kpi WHERE country_code = 'AE' ORDER BY order_date", "qa")
check("vw_daily_sales_kpi fills the days without sales (AE has 40 days)", [str(len(kpi))], ["40"])
check("vw_daily_sales_kpi AE running total ends at 23.00", kpi[-1], "2026-12-08|1|3.00|23.00")

# ---------------------------------------------------------------- customers and orders (PostgreSQL only questions)
psql("""INSERT INTO customers (customer_id, country_code, city_name, updated_at) VALUES
  ('C1','IN','Pune','2026-11-01 10:00:00'), ('C1','IN','Mumbai','2026-11-10 10:00:00'), ('C1','IN',NULL,'2026-11-20 10:00:00'),
  ('C2','AE','Dubai','2026-11-02 10:00:00'),
  ('C3','SA',NULL,'2026-11-03 10:00:00'),
  ('C4','IN','Pune','2026-11-04 10:00:00'), ('C5','AE','Sharjah','2026-11-05 10:00:00')""", "qa")
psql("""INSERT INTO orders (order_id, customer_id, order_date, quantity, item_price) VALUES
  ('O1','C1','2026-11-01',1,5), ('O2','C1','2026-11-15',1,5), ('O3','C2','2026-11-20',1,5), ('O4',NULL,'2026-11-21',1,5)""", "qa")
q2 = run_file(os.path.join(project, "day-03", "sql", "q2_latest_customer_address.sql"), "qa")[0]
check("q2 latest KNOWN address (C1 keeps Mumbai, the newest row has no city)",
      q2, ["C1|IN|Mumbai|2026-11-10 10:00:00", "C2|AE|Dubai|2026-11-02 10:00:00", "C3|SA||2026-11-03 10:00:00",
           "C4|IN|Pune|2026-11-04 10:00:00", "C5|AE|Sharjah|2026-11-05 10:00:00"])
q4 = run_file(os.path.join(project, "day-03", "sql", "q4_first_last_purchase.sql"), "qa")[0]
check("q4 first and last purchase", q4, ["C1|2026-11-01|2026-11-15|14|2", "C2|2026-11-20|2026-11-20|0|1"])
q8 = run_file(os.path.join(project, "day-03", "sql", "q8_customers_never_ordered.sql"), "qa")
check("q8 NOT EXISTS", q8[0], ["C3", "C4", "C5"])
check("q8 LEFT JOIN IS NULL gives the same customers", q8[1], ["C3", "C4", "C5"])
check("q8 NOT IN with a NULL returns nothing, without a NULL returns the row",
      [q8[2][0].split("|")[1], q8[3][0].split("|")[1]], ["0", "1"])
psql("SELECT 1", "qa")
check("q8 the NOT IN trap on real data: NOT IN over orders (one NULL customer) finds none",
      psql("SELECT COUNT(DISTINCT customer_id) FROM customers WHERE customer_id NOT IN (SELECT customer_id FROM orders)", "qa"), ["0"])

# ---------------------------------------------------------------- schema qa1: duplicate order lines
psql("""INSERT INTO clean_sales (order_id, order_date, quantity, country_code, store_id, item_id, item_price, run_id, updated_at) VALUES
  ('ORD-IN-1', '2026-11-05', 2, 'IN', 'S1', 'I1', 10, 'run_20261101_100000', '2026-11-01 10:00:00'),
  ('ORD-IN-1', '2026-11-05', 3, 'IN', 'S1', 'I1', 10, 'run_20261102_100000', '2026-11-02 10:00:00'),
  ('ORD-IN-1', '2026-11-05', 4, 'IN', 'S1', 'I2', 10, 'run_20261101_100000', '2026-11-01 10:00:00'),
  ('ORD-IN-2', '2026-11-05', 1, 'IN', 'S1', 'I1', 10, 'run_20261101_100000', '2026-11-01 10:00:00'),
  ('ORD-IN-2', '2026-11-05', 9, 'IN', 'S1', 'I1', 10, 'run_20261101_110000', '2026-11-01 10:00:00'),
  ('ORD-IN-3', '2026-11-05', 7, 'IN', 'S1', 'I1', 10, 'run_20261101_100000', '2026-11-01 10:00:00')""", "qa1")
q1 = run_file(os.path.join(project, "day-03", "sql", "q1_dedup_order_lines.sql"), "qa1")
check("q1 keeps the newest copy of each order line (order_id, item_id)",
      ["|".join([r.split("|")[0], r.split("|")[6], r.split("|")[2]]) for r in q1[0]],     # order_id, item_id, quantity
      ["ORD-IN-1|I1|3", "ORD-IN-1|I2|4", "ORD-IN-2|I1|9", "ORD-IN-3|I1|7"])
check("q1 ties on updated_at are broken by run_id (the later run wins)", [r for r in q1[0] if r.startswith("ORD-IN-2")][0].split("|")[2], "9")
check("q1 counts the removed duplicate lines", q1[1], ["6|4|2"])

for schema in ["qa", "qa1"]:
    psql("DROP SCHEMA " + schema + " CASCADE")
print("")
if failures:
    print("FAILED:", len(failures), "check(s)")
    sys.exit(1)
print("All checks passed.")
