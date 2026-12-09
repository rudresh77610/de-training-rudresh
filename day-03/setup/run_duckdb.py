# Runs a Day 3 query file on DuckDB over the clean Parquet files (day-01/output/clean).
#   pip3 install duckdb
#   python3 setup/run_duckdb.py day-03/sql/q3_top_products_per_country_month.sql
#   python3 setup/run_duckdb.py day-03/sql/q5_mom_revenue_growth_usd.sql
# Run it from the day-03 folder.
# Questions 2, 4, 8 and the reconciliation need the API tables, so they are PostgreSQL only.

import os
import re
import sys

import duckdb

here = os.path.dirname(os.path.abspath(__file__))
project = os.path.abspath(os.path.join(here, ".."))
os.chdir(project)


def statements(path):
    text = open(path).read()
    text = "\n".join(line for line in text.splitlines() if not line.strip().startswith("--"))
    return [s.strip() for s in text.split(";") if s.strip() != ""]


if len(sys.argv) < 2:
    print("Usage: python3 setup/run_duckdb.py day-03/sql/<file>.sql")
    sys.exit(1)

connection = duckdb.connect()
for sql in statements("setup/duckdb_setup.sql"):
    connection.execute(sql)
for view in ["v_daily_rates", "v_sales_usd", "vw_daily_sales_kpi", "vw_top_products"]:
    for sql in statements("views/" + view + ".sql"):
        connection.execute(sql)

for sql in statements(sys.argv[1]):
    result = connection.execute(sql)
    print(result.df().to_string(index=False))
    print("")
