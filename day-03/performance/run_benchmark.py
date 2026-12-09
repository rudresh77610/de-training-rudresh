# Prints the EXPLAIN ANALYZE execution time (best of 3) of every query on the bench schema.
#   python3 performance/run_benchmark.py
# Steps: psql -d retailco_database -f performance/benchmark_setup.sql   (once)
#        and create the views in the bench schema (this script does it).
import os
import re
import subprocess

here = os.path.dirname(os.path.abspath(__file__))
project = os.path.abspath(os.path.join(here, ".."))
DB = os.getenv("TARGET_DB", "retailco_database")
env = dict(os.environ, PGOPTIONS="-c search_path=bench")


def first_statement(path):
    text = open(path).read()
    text = "\n".join(line for line in text.splitlines() if not line.strip().startswith("--"))
    return [s.strip() for s in text.split(";") if s.strip() != ""][0]


def psql(args):
    result = subprocess.run(["psql", "-X", "-q", "-At", "-v", "ON_ERROR_STOP=1", "-d", DB] + args,
                            capture_output=True, text=True, env=env)
    if result.returncode != 0:
        raise SystemExit(result.stderr)
    return result.stdout


for view in ["v_daily_rates", "v_sales_usd"]:
    psql(["-f", os.path.join(project, "views", view + ".sql")])

queries = [("q1_dedup_order_lines", "Q1 dedup"),
           ("q3_top_products_per_country_month", "Q3 top products"),
           ("q5_mom_revenue_growth_usd", "Q5 month-over-month"),
           ("q6_wtd_mtd_ytd_by_store", "Q6 WTD/MTD/YTD"),
           ("q7_running_total_moving_avg", "Q7 running total")]
for file_name, label in queries:
    sql = first_statement(os.path.join(project, "day-03", "sql", file_name + ".sql"))
    times = []
    for _ in range(3):
        out = psql(["-c", "EXPLAIN (ANALYZE) " + sql])
        times.append(float(re.search(r"Execution Time: ([\d.]+)", out).group(1)))
    print(label.ljust(22), str(round(min(times))).rjust(7), "ms")
