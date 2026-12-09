# PostgreSQL helpers (psycopg2). The connection settings come from the .env file.

import os

import psycopg2
from psycopg2.extras import execute_values


def connect():
    return psycopg2.connect(
        host=os.getenv("DB_HOST", "localhost"),
        port=os.getenv("DB_PORT", "5432"),
        dbname=os.getenv("DB_NAME", "retailco"),
        user=os.getenv("DB_USER", ""),
        password=os.getenv("DB_PASSWORD", ""),
    )


def create_tables(conn, sql_path):
    with open(sql_path) as f:
        sql = f.read()
    cur = conn.cursor()
    cur.execute(sql)
    conn.commit()


def get_watermark(conn, source):
    # the first run has no watermark: start from an old date, so everything is loaded
    cur = conn.cursor()
    cur.execute("SELECT watermark FROM etl_control WHERE source = %s", (source,))
    row = cur.fetchone()
    if row is None:
        return "1900-01-01T00:00:00"
    return row[0].strftime("%Y-%m-%dT%H:%M:%S")


def start_run(conn, run_id, source, start_time):
    cur = conn.cursor()
    cur.execute("INSERT INTO etl_run_log (run_id, source, start_time, status) VALUES (%s, %s, %s, 'running')",
                (run_id, source, start_time))
    conn.commit()


def finish_run(conn, run_id, source, end_time, extracted, loaded, rejected, status, error_message):
    cur = conn.cursor()
    cur.execute("""UPDATE etl_run_log
                   SET end_time = %s, records_extracted = %s, records_loaded = %s,
                       records_rejected = %s, status = %s, error_message = %s
                   WHERE run_id = %s AND source = %s""",
                (end_time, extracted, loaded, rejected, status, error_message, run_id, source))
    conn.commit()


def save_rejects(cur, source, rejects, run_id):
    # a record that was rejected before and is pulled again is not saved twice
    for raw_json, error in rejects:
        cur.execute("""INSERT INTO stg_api_rejects (source, raw_json, error_message, run_id)
                       SELECT %s, %s, %s, %s
                       WHERE NOT EXISTS (SELECT 1 FROM stg_api_rejects WHERE source = %s AND raw_json = %s)""",
                    (source, raw_json, error, run_id, source, raw_json))


def load_orders(conn, rows, rejects, run_id, new_watermark):
    # rows: a list of tuples in this order: order_id, customer_id, order_date, quantity, country_code,
    # store_id, item_id, item_price, status, updated_at, channel
    # Everything below is ONE transaction: if something fails, nothing is saved.
    cur = conn.cursor()
    cur.execute("TRUNCATE stg_orders")
    if len(rows) > 0:
        execute_values(cur, """INSERT INTO stg_orders (order_id, customer_id, order_date, quantity,
                               country_code, store_id, item_id, item_price, status, updated_at, channel, run_id)
                               VALUES %s""", [row + (run_id,) for row in rows])
    # the same order twice in one run: keep the newest one (DISTINCT ON)
    cur.execute("""
        INSERT INTO orders (order_id, customer_id, order_date, quantity, country_code, store_id,
                            item_id, item_price, status, updated_at, channel, run_id)
        SELECT DISTINCT ON (order_id) order_id, customer_id, order_date, quantity, country_code, store_id,
               item_id, item_price, status, updated_at, channel, run_id
        FROM stg_orders
        ORDER BY order_id, updated_at DESC
        ON CONFLICT (order_id) DO UPDATE SET
            customer_id = EXCLUDED.customer_id, order_date = EXCLUDED.order_date,
            quantity = EXCLUDED.quantity, country_code = EXCLUDED.country_code,
            store_id = EXCLUDED.store_id, item_id = EXCLUDED.item_id,
            item_price = EXCLUDED.item_price, status = EXCLUDED.status,
            updated_at = EXCLUDED.updated_at, channel = EXCLUDED.channel,
            run_id = EXCLUDED.run_id, loaded_at = now()
    """)
    save_rejects(cur, "orders", rejects, run_id)
    save_watermark(cur, "orders", new_watermark)
    conn.commit()


def load_customers(conn, rows, rejects, run_id, new_watermark):
    # rows: customer_id, customer_name, email, phone, country_code, city_name, signup_date, updated_at
    # customers is INSERT-ONLY: every new version of a customer is a new row, nothing is overwritten.
    # A version is customer_id + updated_at. If it is already in the table, it is skipped (DO NOTHING).
    cur = conn.cursor()
    cur.execute("TRUNCATE stg_customers")
    if len(rows) > 0:
        execute_values(cur, """INSERT INTO stg_customers (customer_id, customer_name, email, phone,
                               country_code, city_name, signup_date, updated_at, run_id)
                               VALUES %s""", [row + (run_id,) for row in rows])
    cur.execute("""
        INSERT INTO customers (customer_id, customer_name, email, phone, country_code, city_name,
                               signup_date, updated_at, run_id)
        SELECT DISTINCT ON (customer_id, updated_at) customer_id, customer_name, email, phone, country_code,
               city_name, signup_date, updated_at, run_id
        FROM stg_customers
        ORDER BY customer_id, updated_at
        ON CONFLICT (customer_id, updated_at) DO NOTHING
    """)
    save_rejects(cur, "customers", rejects, run_id)
    save_watermark(cur, "customers", new_watermark)
    conn.commit()


def save_watermark(cur, source, new_watermark):
    # None means: no valid record was loaded, so the watermark stays where it was.
    # GREATEST: the watermark never moves backwards.
    if new_watermark is None:
        return
    cur.execute("""INSERT INTO etl_control (source, watermark) VALUES (%s, %s)
                   ON CONFLICT (source) DO UPDATE SET watermark = GREATEST(etl_control.watermark, EXCLUDED.watermark)""",
                (source, new_watermark))
