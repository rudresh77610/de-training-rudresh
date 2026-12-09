# Runs every tests/sql/check_*.sql on the real warehouse. A check returns the rows that BREAK its rule,
# so no rows = PASS.
#   python3 tests/run_sql_checks.py
import glob
import os
import subprocess
import sys

here = os.path.dirname(os.path.abspath(__file__))
DB = os.getenv("TARGET_DB", "retailco_data_warehouse")


def run_checks(database, quiet=False):
    failed = 0
    for path in sorted(glob.glob(os.path.join(here, "sql", "check_*.sql"))):
        name = os.path.basename(path)[:-4]
        sql = "\n".join(l for l in open(path).read().splitlines() if not l.strip().startswith("--")).strip().rstrip(";")
        result = subprocess.run(["psql", "-X", "-q", "-At", "-F", " | ", "-v", "ON_ERROR_STOP=1", "-d", database, "-c", sql],
                                capture_output=True, text=True)
        if result.returncode != 0:
            print("ERROR", name, result.stderr.strip())
            failed = failed + 1
            continue
        rows = [line for line in result.stdout.splitlines() if line != ""]
        if rows:
            failed = failed + 1
            print("FAIL ", name, "-", len(rows), "row(s) break the rule")
            for line in rows[:5]:
                print("       ", line)
        elif not quiet:
            print("PASS ", name)
    return failed


if __name__ == "__main__":
    bad = run_checks(DB)
    print("")
    print("All checks passed." if bad == 0 else str(bad) + " check(s) failed.")
    sys.exit(1 if bad else 0)
