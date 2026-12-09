# Makes data/currency_rates.csv: one rate per currency per day (mock data, fixed seed).
#   python3 setup/make_currency_rates.py
#
# usd_per_unit = how many US dollars 1 unit of the currency is worth.
#   AED and SAR are pegged to the dollar (3.6725 and 3.75 per USD), so their rate never moves.
#   INR floats: it takes a small random step every day around 0.0119 (about 84 INR per USD).

import csv
import os
import random
from datetime import date, timedelta

here = os.path.dirname(os.path.abspath(__file__))
out_path = os.path.join(here, "..", "data", "currency_rates.csv")

rng = random.Random(2026)
start = date(2025, 1, 1)
end = date(2026, 12, 31)

rows = []
inr = 0.0119
day = start
while day <= end:
    inr = inr * (1 + rng.gauss(0, 0.0015))          # a step of about 0.15% a day
    inr = min(max(inr, 0.0105), 0.0130)             # keep it in a believable range
    rows.append([day.isoformat(), "INR", "%.6f" % inr])
    rows.append([day.isoformat(), "AED", "%.6f" % (1 / 3.6725)])
    rows.append([day.isoformat(), "SAR", "%.6f" % (1 / 3.75)])
    day = day + timedelta(days=1)

with open(out_path, "w", newline="") as f:
    writer = csv.writer(f)
    writer.writerow(["rate_date", "currency_code", "usd_per_unit"])
    writer.writerows(rows)
print("Wrote", len(rows), "rows to", out_path)
