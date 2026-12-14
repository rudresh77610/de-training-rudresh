"""Turn the Day 5 JSON files (one big array) into JSON Lines (one record per line).

DuckDB reads JSON Lines safely, and the big order.json array fails.
The original .json files are not changed. A .jsonl file is made next to each one.

Run it once after generate_retail_data.py:
  python3 prepare_jsonl.py                      # uses ../../day-05/output
  python3 prepare_jsonl.py /path/to/output      # another folder
"""
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
folder = sys.argv[1] if len(sys.argv) > 1 else os.path.join(HERE, "..", "..", "day-05", "output")
names = ["order", "customer", "store", "product", "country", "exchange_rate"]

for name in names:
    source = os.path.join(folder, name + ".json")
    target = os.path.join(folder, name + ".jsonl")
    if not os.path.exists(source):
        print("missing:", source, "(run generate_retail_data.py first)")
        sys.exit(1)
    # already converted and not older than the .json file? then skip (a re-run costs nothing)
    if os.path.exists(target) and os.path.getmtime(target) >= os.path.getmtime(source):
        print(name + ".jsonl: up to date, skipped")
        continue
    count = 0
    with open(source) as src, open(target, "w") as out:
        for line in src:
            line = line.strip()
            if line in ("[", "]", ""):
                continue
            if line.startswith(","):
                line = line[1:]
            out.write(line + "\n")
            count += 1
    print(name + ".jsonl:", count, "rows")
