# Runs the Day 3 queries (on retailco_database) and the star schema queries (on the warehouse) and compares the results.
#   python3 analytics/compare_day3_vs_star.py
#   python3 analytics/compare_day3_vs_star.py --as-of "2026-12-07 12:00:00"
# It needs only Python 3 and the psql command. The result is printed and saved in analytics/comparison_result.md.
# Nothing is changed in any database (only SELECT queries run).

import argparse
import csv
import io
import os
import subprocess
import sys

here = os.path.dirname(os.path.abspath(__file__))
project = os.path.abspath(os.path.join(here, ".."))
day3_sql = os.path.abspath(os.path.join(project, "..", "day-03", "day-03", "sql"))

parser = argparse.ArgumentParser()
parser.add_argument("--as-of", default="2026-12-07 12:00:00", help="the 'as of' moment in UTC for the WTD/MTD/YTD query")
parser.add_argument("--day3-db", default=os.getenv("DAY3_DB", "retailco_database"))
parser.add_argument("--star-db", default=os.getenv("TARGET_DB", "retailco_data_warehouse"))
parser.add_argument("--day3-dir", default=day3_sql)
parser.add_argument("--out", default=os.path.join(here, "comparison_result.md"))
args = parser.parse_args()

DEFAULT_AS_OF = "2026-12-07 12:00:00"      # the date written inside both q6 files

# (name, Day 3 file, star file, key columns, value columns)
QUERIES = [
    ("Q5 month-over-month growth", "q5_mom_revenue_growth_usd.sql", "q5_mom_revenue_growth_usd_star.sql",
     ["country_code", "month_start"], ["revenue_usd", "days_with_sales", "prev_month_revenue_usd", "mom_growth_pct"]),
    ("Q6 WTD / MTD / YTD by store", "q6_wtd_mtd_ytd_by_store.sql", "q6_wtd_mtd_ytd_by_store_star.sql",
     ["store_id", "country_code"], ["as_of_local", "wtd_usd", "mtd_usd", "ytd_usd"]),
]
report = []


def say(text=""):
    print(text)
    report.append(text)


def run_sql(database, sql_text):
    command = ["psql", "-X", "-q", "-v", "ON_ERROR_STOP=1", "--csv", "-d", database]
    result = subprocess.run(command, input=sql_text, capture_output=True, text=True)
    if result.returncode != 0:
        print("psql failed on " + database + ":\n" + result.stderr)
        sys.exit(1)
    return list(csv.DictReader(io.StringIO(result.stdout)))


def one_value(database, sql_text):
    rows = run_sql(database, sql_text)
    return list(rows[0].values())[0]


def read_query(folder, name):
    with open(os.path.join(folder, name)) as f:
        return f.read().replace(DEFAULT_AS_OF, args.as_of)


def same_number(a, b):
    if a == b:
        return True
    try:
        return abs(float(a) - float(b)) < 0.005
    except (TypeError, ValueError):
        return False


say("# Day 3 queries vs the star schema")
say()
say("As-of moment (UTC) used for Q6: " + args.as_of + "  |  Day 3 database: " + args.day3_db + "  |  warehouse: " + args.star_db)
say()

all_match = True
for title, day3_file, star_file, keys, values in QUERIES:
    day3_rows = run_sql(args.day3_db, read_query(args.day3_dir, day3_file))
    star_rows = run_sql(args.star_db, read_query(here, star_file))
    day3_by_key = {tuple(r[k] for k in keys): r for r in day3_rows}
    star_by_key = {tuple(r[k] for k in keys): r for r in star_rows}

    only_day3 = sorted(set(day3_by_key) - set(star_by_key))
    only_star = sorted(set(star_by_key) - set(day3_by_key))
    different = []
    for key in sorted(set(day3_by_key) & set(star_by_key)):
        for column in values:
            if not same_number(day3_by_key[key][column], star_by_key[key][column]):
                different.append((key, column, day3_by_key[key][column], star_by_key[key][column]))
    matched = len(day3_by_key) - len(only_day3)
    ok = len(only_day3) == 0 and len(only_star) == 0 and len(different) == 0
    all_match = all_match and ok

    say("## " + title + "  ->  " + ("SAME RESULT" if ok else "DIFFERENT"))
    say()
    say("- rows in Day 3: " + str(len(day3_rows)) + ", rows in star: " + str(len(star_rows)) + ", rows in both: " + str(matched))
    say("- rows only in Day 3: " + str(len(only_day3)) + ", rows only in star: " + str(len(only_star)))
    say("- cells with a different number: " + str(len(different)))
    for key, column, a, b in different[:10]:
        say("    " + "/".join(key) + "  " + column + ":  Day 3 = " + str(a) + "   star = " + str(b))
    for key in only_day3[:5]:
        say("    only in Day 3: " + "/".join(key))
    for key in only_star[:5]:
        say("    only in star: " + "/".join(key))
    say()

# ---- the totals and the reasons for a difference
say("## Totals and possible reasons")
say()
day3_lines = one_value(args.day3_db, "SELECT COUNT(*) FROM clean_sales")
day3_dups = one_value(args.day3_db, "SELECT COUNT(*) FROM (SELECT 1 FROM clean_sales GROUP BY order_id, item_id HAVING COUNT(*) > 1) x")
day3_extra = one_value(args.day3_db, "SELECT COUNT(*) - COUNT(DISTINCT (order_id, item_id)) FROM clean_sales")
day3_null = one_value(args.day3_db, "SELECT COUNT(*) FROM v_sales_usd WHERE amount_usd IS NULL")
day3_sum = one_value(args.day3_db, "SELECT ROUND(COALESCE(SUM(amount_usd), 0), 2) FROM v_sales_usd")
star_lines = one_value(args.star_db, "SELECT COUNT(*) FROM stg_sales")
star_rejects = one_value(args.star_db, "SELECT COUNT(*) FROM stg_sales WHERE reject_reason IS NOT NULL")
star_facts = one_value(args.star_db, "SELECT COUNT(*) FROM fact_sales")
star_sum = one_value(args.star_db, "SELECT ROUND(COALESCE(SUM(amount_usd), 0), 2) FROM fact_sales")
say("| | Day 3 (v_sales_usd) | star (fact_sales) |")
say("|---|---|---|")
say("| sales rows read | " + day3_lines + " | " + star_lines + " (after keeping the newest copy of an order line) |")
say("| order lines that appear more than once | " + day3_dups + " (" + day3_extra + " extra rows are counted in Day 3) | 0 (one row per order line) |")
say("| rows with no USD amount (no rate) | " + day3_null + " (left out of every SUM) | 0 (" + star_rejects + " rejected rows are kept out of the fact) |")
say("| rows used for the totals | " + str(int(day3_lines) - int(day3_null)) + " | " + star_facts + " |")
say("| total USD | " + day3_sum + " | " + star_sum + " |")
say()
say("Reading the table: if the two total USD numbers are equal, the two ways give the same answer. If they are different,")
say("the rows above explain it: Day 3 does not remove a repeated order line, the star keeps only the newest copy; and a sale")
say("with no exchange rate is left out silently in Day 3 (NULL), but is counted or rejected on purpose in the star.")
say()
say("ALL QUERIES GIVE THE SAME RESULT" if all_match else "THE RESULTS ARE DIFFERENT - see the reasons above")

with open(args.out, "w") as out:
    out.write("\n".join(report) + "\n")
print("\nsaved: " + args.out)
