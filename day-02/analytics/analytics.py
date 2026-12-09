# The API analytics layer: builds dim_customer and fact_orders inside PostgreSQL.
#   python3 analytics/analytics.py
#
# It is incremental. Each table has its own watermark in etl_control
# ("analytics_dim_customer" and "analytics_fact_orders"). A run only reads
# customers and orders that were updated after that watermark, and upserts them.
# customers keeps every version of a customer, so dim_customer takes the latest version of each.
# Run it after ingest/ingest.py.

import logging
import os
import sys
from datetime import datetime

from dotenv import load_dotenv

here = os.path.dirname(os.path.abspath(__file__))
project_folder = os.path.join(here, "..")
sys.path.insert(0, os.path.join(project_folder, "ingest"))

import db

log = logging.getLogger("api_analytics")


def setup_logging():
    logs_folder = os.path.join(here, "logs")
    os.makedirs(logs_folder, exist_ok=True)
    log_path = os.path.join(logs_folder, "api_analytics_log_" + datetime.now().strftime("%Y%m%d") + ".txt")
    log.setLevel(logging.INFO)
    log.handlers = []
    for handler in [logging.StreamHandler(), logging.FileHandler(log_path)]:
        handler.setFormatter(logging.Formatter("%(asctime)s  %(levelname)s  %(message)s", "%H:%M:%S"))
        log.addHandler(handler)


def save_watermark(cur, name, value):
    cur.execute("""
        INSERT INTO etl_control (source, watermark) VALUES (%s, %s)
        ON CONFLICT (source) DO UPDATE SET watermark = EXCLUDED.watermark
    """, (name, value))


def build_dim_customer(conn):
    name = "analytics_dim_customer"
    watermark = db.get_watermark(conn, name)
    cur = conn.cursor()
    cur.execute("""
        INSERT INTO dim_customer (customer_id, customer_name, email, phone,
                                  country_code, city_name, signup_date, updated_at)
        SELECT DISTINCT ON (customer_id) customer_id, customer_name, email, phone,
               country_code, city_name, signup_date, updated_at
        FROM customers
        WHERE updated_at > %s
        ORDER BY customer_id, updated_at DESC
        ON CONFLICT (customer_id) DO UPDATE SET
            customer_name = EXCLUDED.customer_name,
            email         = EXCLUDED.email,
            phone         = EXCLUDED.phone,
            country_code  = EXCLUDED.country_code,
            city_name     = EXCLUDED.city_name,
            signup_date   = EXCLUDED.signup_date,
            updated_at    = EXCLUDED.updated_at
    """, (watermark,))
    count = cur.rowcount
    cur.execute("SELECT MAX(updated_at) FROM dim_customer")
    newest = cur.fetchone()[0]
    if newest is not None:
        save_watermark(cur, name, newest)
    conn.commit()
    log.info("dim_customer: %s rows added or updated (watermark was %s)", count, watermark)


def build_fact_orders(conn):
    name = "analytics_fact_orders"
    watermark = db.get_watermark(conn, name)
    cur = conn.cursor()
    cur.execute("""
        INSERT INTO fact_orders (order_id, order_date, customer_id, store_id, item_id,
                                 country_code, channel, status, quantity, item_price,
                                 total_amount, updated_at, run_id)
        SELECT order_id, order_date, customer_id, store_id, item_id,
               country_code, channel, status, quantity, item_price,
               quantity * item_price, updated_at, run_id
        FROM orders
        WHERE updated_at > %s
        ON CONFLICT (order_id) DO UPDATE SET
            order_date   = EXCLUDED.order_date,
            customer_id  = EXCLUDED.customer_id,
            store_id     = EXCLUDED.store_id,
            item_id      = EXCLUDED.item_id,
            country_code = EXCLUDED.country_code,
            channel      = EXCLUDED.channel,
            status       = EXCLUDED.status,
            quantity     = EXCLUDED.quantity,
            item_price   = EXCLUDED.item_price,
            total_amount = EXCLUDED.total_amount,
            updated_at   = EXCLUDED.updated_at,
            run_id       = EXCLUDED.run_id
    """, (watermark,))
    count = cur.rowcount
    cur.execute("SELECT MAX(updated_at) FROM fact_orders")
    newest = cur.fetchone()[0]
    if newest is not None:
        save_watermark(cur, name, newest)
    conn.commit()
    log.info("fact_orders: %s rows added or updated (watermark was %s)", count, watermark)


def main():
    load_dotenv(os.path.join(project_folder, ".env"))
    setup_logging()
    conn = db.connect()
    try:
        db.create_tables(conn, os.path.join(project_folder, "sql", "create_tables.sql"))
        db.create_tables(conn, os.path.join(project_folder, "sql", "analytics_tables.sql"))
        build_dim_customer(conn)
        build_fact_orders(conn)
        log.info("API analytics done")
    except Exception as error:
        conn.rollback()
        log.error("API analytics FAILED. %s", error)
        sys.exit(1)
    finally:
        conn.close()


if __name__ == "__main__":
    main()
