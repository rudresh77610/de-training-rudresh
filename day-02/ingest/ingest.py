# The API pipeline: extract from the mock API, land raw JSON Lines, load PostgreSQL.
#   python3 ingest/ingest.py
#
# For each source (orders, customers):
#   1. read the watermark from the control table
#   2. pull only the records updated after it, page by page
#   3. for EVERY page:
#        - land the raw records as JSON Lines in ingest/raw/api/<source>/dt=<date>/
#        - check every record with the Pydantic model (bad ones go to stg_api_rejects)
#        - load the good ones into the stage table and upsert them into the main table
#        - move the watermark (this is the checkpoint of the page)
#   4. write a row in etl_run_log
# If a run stops on page 30, the pages before it stay loaded and the next run
# continues from the saved watermark.

import json
import logging
import os
import sys
from datetime import datetime, timedelta

from dotenv import load_dotenv
from pydantic import ValidationError

here = os.path.dirname(os.path.abspath(__file__))
project_folder = os.path.join(here, "..")
sys.path.insert(0, here)

import db
from auth import TokenManager
from client import ApiClient
from models import Order, Customer, ORDER_COLUMNS, CUSTOMER_COLUMNS

log = logging.getLogger("api_ingest")
TIME_FORMAT = "%Y-%m-%dT%H:%M:%S"


def setup_logging():
    logs_folder = os.path.join(here, "logs")
    os.makedirs(logs_folder, exist_ok=True)
    log_path = os.path.join(logs_folder, "api_ingest_log_" + datetime.now().strftime("%Y%m%d") + ".txt")
    log.setLevel(logging.INFO)
    log.handlers = []
    for handler in [logging.StreamHandler(), logging.FileHandler(log_path)]:
        handler.setFormatter(logging.Formatter("%(asctime)s  %(levelname)s  %(message)s", "%H:%M:%S"))
        log.addHandler(handler)
    return log_path


def get_page(client, name, watermark, page):
    return client.get("/" + name, {"updated_after": watermark, "page": page, "page_size": 500})


def find_unknown_fields(records, model):
    # fields in the record that the Pydantic model does not know (they stay only in the raw file)
    known = set(model.model_fields)
    count = 0
    names = set()
    for record in records:
        extra = set(record) - known
        if extra:
            count = count + 1
            names = names | extra
    return count, names


def error_text(error):
    # "quantity: quantity must be above 0; customer_id: Field required"
    parts = []
    for item in error.errors():
        field = ".".join(str(x) for x in item["loc"])
        parts.append(field + ": " + item["msg"])
    return "; ".join(parts)


def check_records(records, model, columns):
    good_rows = []
    rejects = []
    newest = None
    for record in records:
        try:
            checked = model.model_validate(record)
        except ValidationError as error:
            rejects.append((json.dumps(record), error_text(error)))
            continue
        good_rows.append(tuple(getattr(checked, column) for column in columns))
        if newest is None or checked.updated_at > newest:
            newest = checked.updated_at
    return good_rows, rejects, newest


def run_source(conn, client, name, run_id):
    if name == "orders":
        model, columns, load = Order, ORDER_COLUMNS, db.load_orders
    else:
        model, columns, load = Customer, CUSTOMER_COLUMNS, db.load_customers

    db.start_run(conn, run_id, name, datetime.now())
    extracted = 0
    loaded = 0
    rejected = 0
    pages_done = 0
    unknown_count = 0
    unknown_names = set()
    try:
        watermark = db.get_watermark(conn, name)     # the start point of THIS run, it does not change below
        log.info("%s: pulling records updated after %s", name, watermark)
        raw_path = os.path.join(here, "raw", "api", name,
                                "dt=" + datetime.now().strftime("%Y-%m-%d"), name + "_" + run_id + ".jsonl")
        os.makedirs(os.path.dirname(raw_path), exist_ok=True)

        page = 1
        with open(raw_path, "w") as raw_file:
            while True:
                body = get_page(client, name, watermark, page)
                records = body["data"]
                last_page = page >= body["total_pages"]

                # 1. land the raw records of this page
                for record in records:
                    raw_file.write(json.dumps(record) + "\n")
                raw_file.flush()

                # 2. tell the log about fields we do not know
                count, names = find_unknown_fields(records, model)
                if count > 0:
                    unknown_count = unknown_count + count
                    unknown_names = unknown_names | names
                    log.warning("%s: page %s: %s record(s) have fields the model does not know: %s "
                                "(kept in the raw file only)", name, page, count, ", ".join(sorted(names)))

                # 3. check them and load this page (one transaction per page)
                good_rows, rejects, newest = check_records(records, model, columns)
                page_watermark = None
                if newest is not None:
                    # The API sorts by updated_at, so after this page everything up to "newest" is loaded.
                    # On a page that is not the last one we step back 1 second: records with the same
                    # updated_at can still wait on the next page. Loading them twice is safe (upsert).
                    if last_page:
                        page_watermark = newest.strftime(TIME_FORMAT)
                    else:
                        page_watermark = (newest - timedelta(seconds=1)).strftime(TIME_FORMAT)
                load(conn, good_rows, rejects, run_id, page_watermark)

                extracted = extracted + len(records)
                loaded = loaded + len(good_rows)
                rejected = rejected + len(rejects)
                pages_done = pages_done + 1
                log.info("%s: page %s of %s saved (%s records so far, watermark %s)",
                         name, page, body["total_pages"], extracted, page_watermark if page_watermark else "(unchanged)")
                if last_page:
                    break
                page = page + 1

        db.finish_run(conn, run_id, name, datetime.now(), extracted, loaded, rejected, "success", None)
        log.info("%s: done. extracted %s, loaded %s, rejected %s", name, extracted, loaded, rejected)
        if unknown_count > 0:
            log.warning("%s: %s record(s) in this run had unknown fields: %s", name, unknown_count,
                        ", ".join(sorted(unknown_names)))
        return True
    except Exception as error:
        conn.rollback()       # only the page that was running is lost, the pages before it stay saved
        if pages_done > 0:
            status = "partial"
            log.error("%s: run STOPPED after %s page(s). %s", name, pages_done, error)
            log.error("%s: those pages are saved. The next run continues from the saved watermark.", name)
        else:
            status = "failed"
            log.error("%s: run FAILED. %s", name, error)
        db.finish_run(conn, run_id, name, datetime.now(), extracted, loaded, rejected, status, str(error))
        return False


def main():
    load_dotenv(os.path.join(project_folder, ".env"))
    log_path = setup_logging()
    run_id = "run_" + datetime.now().strftime("%Y%m%d_%H%M%S")
    base_url = os.getenv("API_BASE_URL", "http://localhost:8000")
    log.info("==== %s | API run started | API: %s ====", run_id, base_url)

    try:
        conn = db.connect()
        db.create_tables(conn, os.path.join(project_folder, "sql", "create_tables.sql"))
    except Exception as error:
        log.error("Could not connect to PostgreSQL: %s", error)
        sys.exit(1)

    client = ApiClient(base_url, TokenManager(base_url))
    all_ok = True
    for name in ["orders", "customers"]:
        if not run_source(conn, client, name, run_id):
            all_ok = False
    conn.close()

    log.info("==== %s | API run finished: %s | log file: %s ====", run_id, "OK" if all_ok else "WITH FAILURES", log_path)
    if not all_ok:
        sys.exit(1)


if __name__ == "__main__":
    main()
