"""Airflow task 2: load the API records of ONE day (Day 2 code, used as it is).

  python3 api_extract.py 2026-12-14 IN

Airflow starts this once per country (IN, AE, SA), so the three can run side by side.
Same date and country = same result, no matter how often or in what order it runs:
  1. It takes only the records whose updated_at is inside that day (00:00:00 to 23:59:59)
     and whose country_code is the given country.
  2. It loads them with Day 2's upsert (same key = the row is replaced, never doubled).
  3. The raw file has a name made from the date, so a re-run replaces it.
  4. It does NOT move Day 2's watermark, so the normal Day 2 run is not disturbed.
"""
import json
import os
import sys
from datetime import datetime, timedelta

from dotenv import load_dotenv
from pydantic import ValidationError

# Day 2's folder. In Docker it is /opt/airflow/retailco_api.
HERE = os.path.dirname(os.path.abspath(__file__))
API_PROJECT = os.getenv("API_PROJECT", os.path.join(HERE, "..", "..", "retailco_api"))
RAW_DIR = os.getenv("RAW_DIR", os.path.join(HERE, "..", "raw"))
sys.path.insert(0, os.path.join(API_PROJECT, "ingest"))

import db                                     # Day 2 files
from auth import TokenManager
from client import ApiClient
from models import Order, Customer, ORDER_COLUMNS, CUSTOMER_COLUMNS

TIME_FORMAT = "%Y-%m-%dT%H:%M:%S"
COUNTRIES = ["IN", "AE", "SA"]


def pull_one_day(client, name, start, end):
    # The API sorts by updated_at, so we can stop at the first record after the day.
    after = (start - timedelta(seconds=1)).strftime(TIME_FORMAT)    # the API gives records AFTER this time
    end_text = end.strftime(TIME_FORMAT)
    records = []
    page = 1
    while True:
        body = client.get("/" + name, {"updated_after": after, "page": page, "page_size": 500})
        for record in body["data"]:
            if record["updated_at"] >= end_text:
                return records
            records.append(record)
        if page >= body["total_pages"]:
            return records
        page = page + 1


def only_this_country(records, country):
    # country codes can be dirty (" in "), so clean them the same way Day 2 does.
    # A record with an unknown or missing country is kept in every task: the check below
    # rejects it, and the reject is saved only once (Day 2 skips a reject it already has).
    kept = []
    for record in records:
        code = str(record.get("country_code") or "").strip().upper()
        if code == country or code not in COUNTRIES:
            kept.append(record)
    return kept


def check(records, model, columns):
    good_rows = []
    rejects = []
    for record in records:
        try:
            checked = model.model_validate(record)
        except ValidationError as error:
            rejects.append((json.dumps(record), str(error)))
            continue
        good_rows.append(tuple(getattr(checked, column) for column in columns))
    return good_rows, rejects


def main():
    if len(sys.argv) < 3 or sys.argv[2].upper() not in COUNTRIES:
        print("Use: python3 api_extract.py <date> <IN|AE|SA>")
        sys.exit(2)
    day = datetime.strptime(sys.argv[1], "%Y-%m-%d")        # the logical date, like 2026-12-14
    country = sys.argv[2].upper()                           # IN, AE or SA
    start = day
    end = day + timedelta(days=1)
    # Secrets come from environment variables (set by docker compose from day08/.env).
    # load_dotenv does not replace a variable that is already set. It only helps when
    # you run this file by hand on your Mac with Day 2's .env.
    load_dotenv(os.path.join(API_PROJECT, ".env"))
    base_url = os.getenv("API_BASE_URL", "http://localhost:8000")

    conn = db.connect()
    db.create_tables(conn, os.path.join(API_PROJECT, "sql", "create_tables.sql"))
    client = ApiClient(base_url, TokenManager(base_url))

    for name in ["orders", "customers"]:
        if name == "orders":
            model, columns, load = Order, ORDER_COLUMNS, db.load_orders
        else:
            model, columns, load = Customer, CUSTOMER_COLUMNS, db.load_customers
        run_id = "airflow_" + sys.argv[1] + "_" + country + "_" + name
        db.start_run(conn, run_id, name, datetime.now())
        try:
            records = only_this_country(pull_one_day(client, name, start, end), country)

            raw_path = os.path.join(RAW_DIR, "api", name, "dt=" + sys.argv[1], name + "_" + country + ".jsonl")
            os.makedirs(os.path.dirname(raw_path), exist_ok=True)
            with open(raw_path, "w") as raw_file:                  # "w" = a re-run replaces the file
                for record in records:
                    raw_file.write(json.dumps(record) + "\n")

            good_rows, rejects = check(records, model, columns)
            load(conn, good_rows, rejects, run_id, None)             # None = do not move the watermark
            db.finish_run(conn, run_id, name, datetime.now(), len(records), len(good_rows), len(rejects), "success", None)
            print(name, sys.argv[1], country, ": extracted", len(records), "loaded", len(good_rows), "rejected", len(rejects))
        except Exception as error:
            conn.rollback()
            db.finish_run(conn, run_id, name, datetime.now(), 0, 0, 0, "failed", str(error))
            print(name, sys.argv[1], country, ": FAILED", error)
            sys.exit(1)                                              # Airflow sees this and retries
    conn.close()


if __name__ == "__main__":
    main()
