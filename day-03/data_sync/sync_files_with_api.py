# Makes the input files of the file pipeline match the data of the mock API.
#
#   python3 data_sync/sync_files_with_api.py               copy what the API has now into the files
#   python3 data_sync/sync_files_with_api.py --new-today   first add new orders for today to the API,
#                                                          then copy everything into the files
#
# The mock API must be running (python3 mock_api/app.py inside day-02).
# Nothing in day-02 is changed. This script only reads from the API
# (and, with --new-today, calls its /admin/simulate address).
#
# What it writes: day-01/data/sales_orders_<date>.csv and .json, one pair per order_date.
# The orders are split between the two formats by country (India goes to the CSV, UAE and Saudi go to the JSON),
# because the file pipeline reads both formats.
# The order_id keeps the number of the API order: ORD-API-000123 becomes ORD-IN-000123
# (the country of the order is in the id).

import argparse
import csv
import json
import os
import shutil
import sys
from datetime import datetime

import requests
from dotenv import load_dotenv

here = os.path.dirname(os.path.abspath(__file__))
root = os.path.abspath(os.path.join(here, "..", ".."))           # de-training-rudresh
api_folder = os.path.join(root, "day-02")
files_folder = os.path.join(root, "day-01", "data")
stale_folder = os.path.join(root, "_to_delete", "stale_input_files")

sys.path.insert(0, os.path.join(api_folder, "ingest"))
from auth import TokenManager       # the token code of the API pipeline (only used, not changed)
from client import ApiClient        # the retry and rate limit code of the API pipeline

load_dotenv(os.path.join(api_folder, ".env"))
base_url = os.getenv("API_BASE_URL", "http://localhost:8000")

sales_columns = ["order_id", "order_date", "quantity", "country_code", "store_id",
                 "item_id", "item_type", "item_category", "item_price"]


def read_catalog():
    # item_id -> (item_type, item_category). The API orders only have the item_id.
    catalog = {}
    with open(os.path.join(here, "item_catalog.csv"), newline="") as f:
        for row in csv.DictReader(f):
            catalog[row["item_id"]] = (row["item_type"], row["item_category"])
    return catalog


def get_all_orders(client):
    orders = []
    page = 1
    while True:
        body = client.get("/orders", {"updated_after": "", "page": page, "page_size": 500})
        orders.extend(body["data"])
        print("  orders page", page, "of", body["total_pages"])
        if page >= body["total_pages"]:
            break
        page = page + 1
    return orders


def is_real_date(text):
    try:
        datetime.strptime(text, "%Y-%m-%d")
        return True
    except (ValueError, TypeError):
        return False


def make_file_row(order, catalog):
    number = order["order_id"].split("-")[-1]                      # ORD-API-000123 -> 000123
    country = order.get("country_code", "")
    item_id = order.get("item_id", "")
    if item_id not in catalog:
        raise Exception("Item " + str(item_id) + " is not in item_catalog.csv (order " + order["order_id"] + ")")
    return {
        "order_id": "ORD-" + country + "-" + number,
        "order_date": order.get("order_date", ""),
        "quantity": order.get("quantity", ""),
        "country_code": country,
        "store_id": order.get("store_id", ""),
        "item_id": item_id,
        "item_type": catalog[item_id][0],
        "item_category": catalog[item_id][1],
        "item_price": order.get("item_price", ""),
    }


def write_csv(path, rows):
    temp_path = path + ".tmp"
    with open(temp_path, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(sales_columns)
        for row in rows:
            writer.writerow([row[c] for c in sales_columns])
    os.replace(temp_path, path)


def write_json(path, rows):
    records = []
    for row in rows:
        record = {c: row[c] for c in sales_columns[:5]}
        record["item"] = {c: row[c] for c in sales_columns[5:]}
        records.append(record)
    temp_path = path + ".tmp"
    with open(temp_path, "w") as f:
        json.dump(records, f, indent=2)
    os.replace(temp_path, path)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--new-today", action="store_true",
                        help="first add new orders for today to the API (POST /admin/simulate)")
    args = parser.parse_args()

    if args.new_today:
        response = requests.post(base_url + "/admin/simulate", timeout=30)
        print("New data for today added to the API:", response.json())

    client = ApiClient(base_url, TokenManager(base_url))
    catalog = read_catalog()
    print("Reading the orders from", base_url)
    orders = get_all_orders(client)

    # group the orders by order_date. A date that is not a real date goes to today's files.
    today = datetime.now().strftime("%Y-%m-%d")
    groups = {}
    bad_date_rows = 0
    for order in orders:
        row = make_file_row(order, catalog)
        file_date = row["order_date"]
        if not is_real_date(file_date):
            file_date = today
            bad_date_rows = bad_date_rows + 1
        groups.setdefault(file_date.replace("-", ""), []).append(row)

    os.makedirs(files_folder, exist_ok=True)
    written = set()
    csv_rows = 0
    json_rows = 0
    for date in sorted(groups):
        rows = groups[date]
        india_rows = [r for r in rows if r["country_code"] == "IN"]       # India -> CSV
        other_rows = [r for r in rows if r["country_code"] != "IN"]      # the other countries (AE, SA) -> JSON
        if len(india_rows) > 0:
            write_csv(os.path.join(files_folder, "sales_orders_" + date + ".csv"), india_rows)
            written.add("sales_orders_" + date + ".csv")
            csv_rows = csv_rows + len(india_rows)
        if len(other_rows) > 0:
            write_json(os.path.join(files_folder, "sales_orders_" + date + ".json"), other_rows)
            written.add("sales_orders_" + date + ".json")
            json_rows = json_rows + len(other_rows)

    # old sales files that are not part of this export are moved away (not deleted)
    moved = []
    for name in sorted(os.listdir(files_folder)):
        if name.startswith("sales_orders_") and name not in written:
            os.makedirs(stale_folder, exist_ok=True)
            shutil.move(os.path.join(files_folder, name), os.path.join(stale_folder, name))
            moved.append(name)

    # the check: the files must hold exactly what the API holds
    api_amount = 0.0
    for order in orders:
        api_amount = api_amount + order.get("quantity", 0) * order.get("item_price", 0)
    file_amount = 0.0
    for rows in groups.values():
        for row in rows:
            file_amount = file_amount + row["quantity"] * row["item_price"]

    print("")
    print("API orders:", len(orders), "| file rows:", csv_rows + json_rows,
          "(csv " + str(csv_rows) + ", json " + str(json_rows) + ")")
    print("Amount (quantity x price): API", round(api_amount, 2), "| files", round(file_amount, 2))
    print("File dates written:", len(groups), "| rows with a wrong order_date put in today's files:", bad_date_rows)
    if len(moved) > 0:
        print("Old files moved to _to_delete/stale_input_files:", ", ".join(moved))
    if len(orders) != csv_rows + json_rows or round(api_amount, 2) != round(file_amount, 2):
        print("WARNING: the files do not match the API")
        sys.exit(1)
    print("OK: the files match the API.")


if __name__ == "__main__":
    main()
