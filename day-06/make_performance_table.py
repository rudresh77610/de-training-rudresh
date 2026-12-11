"""Fill the result tables of PERFORMANCE.md from the files the other scripts saved.

It reads (the ones that exist):
  baseline_gold.json          from  python3 baseline_gold.py
  baseline_gold_tuned.json    from  python3 baseline_gold.py tuned
  lake_files_before.json      from  python3 check_lake_files.py before
  lake_files_after.json       from  python3 check_lake_files.py after

It writes two tables between the lines <!-- RESULTS:START --> and <!-- RESULTS:END --> in PERFORMANCE.md
and prints them. A number that was not measured yet shows "not run yet". It needs no Spark.

Run it from the day-06 folder:
  python3 make_performance_table.py
"""
import json
import os

HERE = os.path.dirname(os.path.abspath(__file__))
REPORT = os.path.join(HERE, "PERFORMANCE.md")
START = "<!-- RESULTS:START -->"
END = "<!-- RESULTS:END -->"


def load(name):
    path = os.path.join(HERE, name)
    if os.path.exists(path):
        with open(path) as f:
            return json.load(f)
    return None


def show(data, key):
    if data is None or key not in data:
        return "not run yet"
    return str(data[key])


def change(before, after):
    """Percent change from before to after, as text."""
    try:
        before, after = float(before), float(after)
    except (TypeError, ValueError):
        return ""
    if before == 0:
        return ""
    return "%+.0f%%" % ((after - before) / before * 100)


gold = load("baseline_gold.json")
tuned = load("baseline_gold_tuned.json")
files_before = load("lake_files_before.json")
files_after = load("lake_files_after.json")

# ---------------- table 1: the Gold job ----------------
lines = []
lines.append("**Gold job: original and tuned** (`baseline_gold.py`)")
lines.append("")
lines.append("| Metric | Original Gold | Tuned Gold | Change |")
lines.append("|---|---|---|---|")
metrics = [
    ("Runtime (seconds)", "runtime_seconds"),
    ("Jobs", "jobs"),
    ("Stages run", "stages_run"),
    ("Stages skipped (reused)", "stages_skipped"),
    ("Tasks run", "tasks_run"),
    ("Shuffle read (MB)", "shuffle_read_mb"),
    ("Shuffle write (MB)", "shuffle_write_mb"),
    ("Largest task (seconds)", "largest_task_seconds"),
]
for label, key in metrics:
    b, a = show(gold, key), show(tuned, key)
    lines.append("| %s | %s | %s | %s |" % (label, b, a, change(b, a)))
lines.append("")
lines.append("Measured: original %s, tuned %s." % (show(gold, "recorded_at"), show(tuned, "recorded_at")))
lines.append("")

# ---------------- table 2: the files ----------------
lines.append("**Files in the lake: before and after compaction** (`check_lake_files.py`)")
lines.append("")
lines.append("| Table | Files before | Files after | Average file before (MB) | Average file after (MB) |")
lines.append("|---|---|---|---|---|")
tables_b = files_before["tables"] if files_before else {}
tables_a = files_after["tables"] if files_after else {}
names = list(tables_b.keys()) + [n for n in tables_a.keys() if n not in tables_b]
for name in names:
    b, a = tables_b.get(name), tables_a.get(name)
    lines.append("| `%s` | %s | %s | %s | %s |" % (
        name,
        b["files"] if b else "-",
        a["files"] if a else "-",
        b["avg_mb"] if b else "-",
        a["avg_mb"] if a else "-"))
if not names:
    lines.append("| not run yet | | | | |")
lines.append("| **Total** | %s | %s | | |" % (show(files_before, "total_files"), show(files_after, "total_files")))
lines.append("")

text = "\n".join(lines)
print(text)

# ---------------- write it into PERFORMANCE.md ----------------
with open(REPORT) as f:
    report = f.read()
if START in report and END in report:
    first = report.index(START) + len(START)
    last = report.index(END)
    report = report[:first] + "\n\n" + text + "\n" + report[last:]
    with open(REPORT, "w") as f:
        f.write(report)
    print("\nPERFORMANCE.md updated.")
else:
    print("\nPERFORMANCE.md has no results markers; nothing written.")
