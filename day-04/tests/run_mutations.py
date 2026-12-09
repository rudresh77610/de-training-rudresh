# Proves the SQL checks can FAIL: copies the warehouse, breaks the copy on purpose, and expects a failure.
#   python3 tests/run_mutations.py
import os
import subprocess
import sys

here = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, here)
from run_sql_checks import run_checks

SOURCE = os.getenv("TARGET_DB", "retailco_data_warehouse")
COPY = "dwh_mutation_copy"

mutations = [
    ("two current rows for one store (index dropped in the copy)", "DROP INDEX ux_dim_store_current; UPDATE dim_store SET is_current = true WHERE store_sk = (SELECT min(store_sk) FROM dim_store WHERE NOT is_current AND store_sk > 0)", "check_01"),
    ("no current row for one product", "UPDATE dim_product SET is_current = false WHERE product_sk = (SELECT min(product_sk) FROM dim_product WHERE is_current AND product_sk > 0)", "check_02"),
    ("overlapping dates in dim_store", "UPDATE dim_store SET effective_to = effective_to + 5 WHERE store_sk = (SELECT min(store_sk) FROM dim_store WHERE NOT is_current AND store_sk > 0)", "check_03"),
    ("gap in dim_product dates", "UPDATE dim_product SET effective_to = effective_to - 1 WHERE product_sk = (SELECT min(product_sk) FROM dim_product WHERE NOT is_current AND product_sk > 0)", "check_04"),
    ("a fact row deleted", "DELETE FROM fact_sales WHERE ctid = (SELECT min(ctid) FROM fact_sales)", "check_05"),
    ("a fact amount changed", "UPDATE fact_sales SET amount_usd = amount_usd + 1 WHERE ctid = (SELECT min(ctid) FROM fact_sales)", "check_05"),
    ("a fact points to the wrong store version", "UPDATE fact_sales SET store_sk = (SELECT store_sk FROM dim_store WHERE store_id = fact_sales.store_id AND is_current) "
        "WHERE store_id = 'S010' AND order_date < '2026-11-20'", "check_07"),
    ("an aggregate row changed", "UPDATE agg_sales_daily_store SET amount_usd = amount_usd + 5 WHERE ctid = (SELECT min(ctid) FROM agg_sales_daily_store)", "check_08"),
    ("audit column left as pending", "UPDATE dim_customer SET batch_id = 'pending' WHERE customer_sk = (SELECT min(customer_sk) FROM dim_customer WHERE customer_sk > 0)", "check_09"),
    ("inventory KPI changed", "UPDATE agg_inventory_kpi SET out_of_stock_items = out_of_stock_items + 1 WHERE ctid = (SELECT min(ctid) FROM agg_inventory_kpi)", "check_10"),
]


def run(sql, database="postgres"):
    return subprocess.run(["psql", "-X", "-q", "-v", "ON_ERROR_STOP=1", "-d", database, "-c", sql], capture_output=True, text=True)


missed = 0
for label, sql, expected in mutations:
    run("DROP DATABASE IF EXISTS " + COPY)
    made = run("CREATE DATABASE " + COPY + " TEMPLATE " + SOURCE)
    if made.returncode != 0:
        print(made.stderr)
        sys.exit(1)
    changed = run(sql, COPY)
    if changed.returncode != 0:
        print("could not apply the mutation:", label, changed.stderr)
        sys.exit(1)
    import io, contextlib
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        failed = run_checks(COPY, quiet=True)
    caught = ("FAIL  " + [c for c in [expected]][0]) in out.getvalue() or ("FAIL  " + expected) in out.getvalue()
    caught = any(line.startswith("FAIL") and expected in line for line in out.getvalue().splitlines())
    print("CAUGHT" if caught else "MISSED", "-", label, "(" + expected + ")")
    if not caught:
        missed = missed + 1
run("DROP DATABASE IF EXISTS " + COPY)
print("")
print("All broken copies were caught." if missed == 0 else str(missed) + " mutation(s) were NOT caught.")
sys.exit(1 if missed else 0)
