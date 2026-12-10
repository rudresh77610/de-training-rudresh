"""Retail data generator (Python 3, standard library only).

Makes TWO datasets for 1 Sep 2026 - 30 Nov 2026:
  1) CSV  : India only      -> india_all_data.csv  (one flat file, one row per order line)
                               + india_store.csv, india_product.csv, india_exchange_rate.csv
  2) JSON : UAE + Saudi     -> order.json (nested items), customer.json, store.json,   (masters for UAE + Saudi)
                               product.json, country.json, exchange_rate.json
Saudi Arabia is exactly 70% of the JSON orders, UAE is 30%.

Usage: python3 generate_retail_data.py [--india-orders 2000000] [--gulf-orders 3000000]
                                       [--saudi-share 0.7] [--out ./output] [--seed 42] [--jsonl]
"""
import argparse, csv, json, os, random, datetime as dt

ap = argparse.ArgumentParser()
ap.add_argument("--india-orders", type=int, default=2_000_000)
ap.add_argument("--gulf-orders", type=int, default=3_000_000)
ap.add_argument("--saudi-share", type=float, default=0.7)
ap.add_argument("--out", default="./output")
ap.add_argument("--seed", type=int, default=42)
ap.add_argument("--jsonl", action="store_true",
                help="write order.jsonl (one order per line) instead of order.json (one big array)")
args = ap.parse_args()
random.seed(args.seed)
os.makedirs(args.out, exist_ok=True)

START, END = dt.date(2026, 9, 1), dt.date(2026, 11, 30)
DAYS = (END - START).days + 1

# country_code: (currency, timezone, aliases, usd_per_unit, region, cities, phone prefix)
COUNTRIES = {
    "IN": ("INR", "Asia/Kolkata", ["India", "IND"], 0.012, "APAC", ["Mumbai", "Delhi", "Bengaluru", "Pune", "Chennai"], "+91"),
    "AE": ("AED", "Asia/Dubai", ["UAE", "United Arab Emirates"], 0.2723, "MEA", ["Dubai", "Abu Dhabi", "Sharjah"], "+971"),
    "SA": ("SAR", "Asia/Riyadh", ["KSA", "Saudi Arabia"], 0.2667, "MEA", ["Riyadh", "Jeddah", "Dammam"], "+966"),
}
FIRST = "Aarav Priya Ravi Anita Rohan Neha Omar Fatima Khalid Aisha Yusuf Mariam Hassan Layla Sara Ahmed".split()
LAST = "Sharma Patel Singh Kumar Gupta Khan Al-Farsi Al-Harbi Al-Qahtani Hassan Ibrahim Mansour Rao Iyer".split()
TYPES = {"Electronics": ["Phone", "Laptop", "Headphones", "Camera"], "Grocery": ["Snacks", "Beverages", "Produce"],
         "Apparel": ["Shirt", "Shoes", "Jacket"], "Home": ["Kitchen", "Furniture", "Decor"]}
CHANNELS, CH_W = ["online", "in_store", "mobile_app"], [3, 5, 2]
STATUSES = ["completed"] * 4 + ["shipped", "cancelled", "returned"]

def iso(x): return x.isoformat()
def out(name): return os.path.join(args.out, name)

def write_json_list(name, rows):
    with open(out(name), "w") as f:
        f.write("[\n")
        for i, r in enumerate(rows):
            f.write(("," if i else "") + json.dumps(r, separators=(",", ":")) + "\n")
        f.write("]\n")

# ---------- exchange rates (daily, small random drift) ----------
rate = {}          # (date, country) -> usd_per_unit
rate_rows = []
current = {cc: v[3] for cc, v in COUNTRIES.items()}
for i in range(DAYS):
    day = START + dt.timedelta(i)
    for cc, v in COUNTRIES.items():
        drift = 0.0005 if cc in ("AE", "SA") else 0.004   # AED and SAR are pegged to USD, so tiny drift
        current[cc] *= 1 + random.uniform(-drift, drift)
        rate[(day, cc)] = round(current[cc], 6)
        rate_rows.append({"rate_date": iso(day), "currency_code": v[0], "usd_per_unit": rate[(day, cc)], "_cc": cc})

# ---------- products (shared, prices in USD) ----------
products = []
for i in range(1, 5001):
    t = random.choice(list(TYPES)); cat = random.choice(TYPES[t])
    price = random.uniform(1, 900) if t == "Electronics" else random.uniform(1, 150)
    products.append({"item_id": f"P{i:05d}", "description": f"{cat} item {i}", "item_type": t, "item_category": cat,
                     "list_price": round(price, 2),
                     "effective_from": iso(dt.date(2024, 1, 1) + dt.timedelta(random.randint(0, 600)))})

# ---------- stores and customers per country ----------
STORE_COUNT = {"IN": 200, "AE": 80, "SA": 150}
CUST_COUNT = {"IN": 400_000, "AE": 90_000, "SA": 210_000}
stores, customers = {}, {}
stores_by_cc = {cc: [] for cc in COUNTRIES}
cust_by_cc = {cc: [] for cc in COUNTRIES}
n = 0
for cc in COUNTRIES:
    for _ in range(STORE_COUNT[cc]):
        n += 1; city = random.choice(COUNTRIES[cc][5]); sid = f"S{n:04d}"
        stores[sid] = {"store_id": sid, "store_name": f"{city} Store {n}", "country_code": cc, "city_name": city,
                       "manager": f"{random.choice(FIRST)} {random.choice(LAST)}", "region": COUNTRIES[cc][4],
                       "effective_from": iso(dt.date(2024, 1, 1) + dt.timedelta(random.randint(0, 600)))}
        stores_by_cc[cc].append(sid)
n = 0
for cc in COUNTRIES:
    for _ in range(CUST_COUNT[cc]):
        n += 1; fn, ln = random.choice(FIRST), random.choice(LAST); cid = f"C{n:07d}"
        customers[cid] = {"customer_id": cid, "customer_name": f"{fn} {ln}", "email": f"{fn.lower()}.{ln.lower()}{n}@example.com",
                          "phone": COUNTRIES[cc][6] + str(random.randint(5 * 10**8, 9 * 10**8 + 99999999)),
                          "country_code": cc, "city_name": random.choice(COUNTRIES[cc][5]),
                          "signup_date": iso(dt.date(2022, 1, 1) + dt.timedelta(random.randint(0, 1400)))}
        cust_by_cc[cc].append(cid)

def make_order(order_no, cc):
    """Returns (order dict with nested items, store, customer, rate, day)."""
    sid = random.choice(stores_by_cc[cc]); cid = random.choice(cust_by_cc[cc])
    day = START + dt.timedelta(random.randrange(DAYS)); r = rate[(day, cc)]
    items = []
    for p in random.sample(products, random.choices([1, 2, 3, 4, 5], [40, 30, 15, 10, 5])[0]):
        items.append({"item_id": p["item_id"], "quantity": random.randint(1, 4),
                      "item_price": round(p["list_price"] / r * random.uniform(0.95, 1.0), 2)})
    order = {"order_id": f"O{order_no:08d}", "order_date": iso(day), "store_id": sid, "country_code": cc,
             "customer_id": cid, "channel": random.choices(CHANNELS, CH_W)[0], "status": random.choice(STATUSES), "items": items}
    return order, r

# ---------- JSON dataset: UAE + Saudi (Saudi = saudi_share of orders) ----------
used_cc = ["AE", "SA"]
saudi_per_100 = round(args.saudi_share * 100)
ORDER_FILE = "order.jsonl" if args.jsonl else "order.json"
with open(out(ORDER_FILE), "w") as f:
    if not args.jsonl:
        f.write("[\n")
    for i in range(1, args.gulf_orders + 1):
        cc = "SA" if (i % 100) < saudi_per_100 else "AE"     # exactly 70 of every 100 orders are Saudi
        order, _ = make_order(i, cc)
        comma = "," if (i > 1 and not args.jsonl) else ""
        f.write(comma + json.dumps(order, separators=(",", ":")) + "\n")
    if not args.jsonl:
        f.write("]\n")
write_json_list("customer.json", [c for cc in used_cc for c in (customers[x] for x in cust_by_cc[cc])])
write_json_list("store.json", [stores[s] for cc in used_cc for s in stores_by_cc[cc]])
write_json_list("product.json", products)
write_json_list("country.json", [{"country_code": cc, "currency_code": COUNTRIES[cc][0], "timezone": COUNTRIES[cc][1],
                                  "aliases": COUNTRIES[cc][2]} for cc in used_cc])
write_json_list("exchange_rate.json", [{k: v for k, v in r.items() if k != "_cc"} for r in rate_rows if r["_cc"] in used_cc])

# ---------- CSV dataset: India only, everything joined into one flat file ----------
cols = ["order_id", "order_date", "channel", "status", "line_no", "item_id", "description", "item_type", "item_category",
        "list_price_usd", "product_effective_from", "quantity", "item_price", "line_total_local", "line_total_usd",
        "store_id", "store_name", "store_city", "manager", "region", "store_effective_from",
        "country_code", "currency_code", "timezone", "aliases", "usd_per_unit",
        "customer_id", "customer_name", "email", "phone", "customer_country_code", "customer_city", "signup_date"]
P = {p["item_id"]: p for p in products}
c = COUNTRIES["IN"]
with open(out("india_all_data.csv"), "w", newline="") as f:
    w = csv.writer(f); w.writerow(cols)
    for i in range(1, args.india_orders + 1):
        order, r = make_order(5_000_000 + i, "IN")     # India order ids start at O05000001 so they never clash with JSON ids
        s = stores[order["store_id"]]; cu = customers[order["customer_id"]]
        for line_no, it in enumerate(order["items"], 1):
            p = P[it["item_id"]]; total = round(it["quantity"] * it["item_price"], 2)
            w.writerow([order["order_id"], order["order_date"], order["channel"], order["status"], line_no,
                        it["item_id"], p["description"], p["item_type"], p["item_category"], p["list_price"], p["effective_from"],
                        it["quantity"], it["item_price"], total, round(total * r, 2),
                        s["store_id"], s["store_name"], s["city_name"], s["manager"], s["region"], s["effective_from"],
                        "IN", c[0], c[1], "|".join(c[2]), r,
                        cu["customer_id"], cu["customer_name"], cu["email"], cu["phone"], cu["country_code"], cu["city_name"], cu["signup_date"]])

# ---------- India master files (CSV): store, product, exchange rate ----------
def write_csv_list(name, rows, fields):
    with open(out(name), "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fields); w.writeheader(); w.writerows(rows)

write_csv_list("india_store.csv", [stores[s] for s in stores_by_cc["IN"]],
               ["store_id", "store_name", "country_code", "city_name", "manager", "region", "effective_from"])
write_csv_list("india_product.csv", products,
               ["item_id", "description", "item_type", "item_category", "list_price", "effective_from"])
write_csv_list("india_exchange_rate.csv",
               [{k: v for k, v in r.items() if k != "_cc"} for r in rate_rows if r["_cc"] == "IN"],
               ["rate_date", "currency_code", "usd_per_unit"])
print("DONE")
