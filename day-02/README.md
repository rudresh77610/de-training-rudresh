# RetailCo API pipeline

A separate pipeline from the file ETL (`../retailco_etl`). It pulls orders and customers from a mock API and loads them incrementally into PostgreSQL. It has its own ingest and its own analytics layer. It shares nothing with the file pipeline.

## What it does
```
Mock API -> ingest (token, retry, raw JSON Lines) -> Pydantic check -> stg tables -> upsert into orders / customers -> analytics (dim_customer, fact_orders)
```

## Folder structure
```
retailco_api/
├── .env               secrets and database settings (not in git)
├── .env.example       the same keys with example values
├── requirements.txt   Python packages
├── mock_api/
│   ├── app.py         the FastAPI web server (/token, /orders, /customers)
│   └── logic.py       the data and rules of the fake API (no FastAPI inside, so tests can use it)
├── ingest/
│   ├── ingest.py      main script: extract, check, load
│   ├── auth.py        gets and refreshes the token
│   ├── client.py      calls the API: rate limit and retry
│   ├── models.py      Pydantic models for orders and customers
│   ├── db.py          PostgreSQL helpers
│   └── raw/api/       raw responses as JSON Lines (made when it runs, not in git)
├── analytics/
│   └── analytics.py   builds dim_customer and fact_orders in PostgreSQL
├── sql/
│   ├── create_tables.sql      control, run log, rejects, stage and main tables
│   └── analytics_tables.sql   dim_customer and fact_orders
└── tests/test_api.py  5 pytest tests
```

## Setup (once)
```
pip3 install -r requirements.txt
brew install postgresql@15            # or any recent version
brew services start postgresql@15
createdb retailco
cp .env.example .env                  # then put your Mac user name in DB_USER
```
`.env` holds the API client ID and secret and the database settings. Never commit it.

## How to run
Run all commands from inside `retailco_api`.

1. Start the mock API in one terminal and leave it running:
```
python3 mock_api/app.py
```
2. In a second terminal, load the data:
```
python3 ingest/ingest.py
```
3. Build the analytics tables:
```
python3 analytics/analytics.py
```

To test the incremental load and the schema change:
```
curl -X POST http://localhost:8000/admin/simulate       # new orders and changed orders
curl -X POST http://localhost:8000/admin/add_channel    # a new field "channel" appears
python3 ingest/ingest.py                                # pulls only what changed
python3 analytics/analytics.py                          # updates only what changed
```

To test extra and missing fields:
```
curl -X POST http://localhost:8000/admin/schema_change
python3 ingest/ingest.py
```
- 40 orders get 2 extra fields (`discount_percent`, `coupon_code`): they load normally, and the extra fields stay only in the raw files.
- 10 orders lose the required field `status`: they are rejected and saved in `stg_api_rejects`.
- 20 customers lose the optional fields `phone` and `city_name`: they load with empty values.

## See the data in Chrome
With the mock API running, open:
- `http://localhost:8000/view/orders`
- `http://localhost:8000/view/customers`

They show a table of 50 rows per page with Previous and Next links (`?page=2&page_size=100`, up to 500). They need no token. These pages only show the data. The real `/orders` and `/customers` endpoints still need a token.

## Tests
```
python3 -m pytest tests -v
```
5 tests: retry with backoff, giving up after 5 retries, token refresh, incremental pull, the new `channel` field. They use a small local server, so no database is needed.

## Ingest
- **Token:** OAuth2 client credentials. The token lasts 15 minutes and is refreshed automatically (also after a 401). The client ID and secret come from `.env`.
- **Rate limit:** at most 60 requests per minute.
- **Retry:** on HTTP 429 and 5xx, with waits of 1, 2, 4, 8 and 16 seconds. After 5 retries the run stops with a clear log message.
- **Raw files:** every page is saved as JSON Lines in `ingest/raw/api/<source>/dt=<date>/`.
- **Cleaning and validation:** each record is checked with a Pydantic model. Two small cleaning steps run first: `country_code` has its spaces removed and is made uppercase (` in ` becomes `IN`), and empty text in the optional fields `channel`, `phone` and `city_name` becomes NULL. The raw files keep the original values. A record that still fails goes to `stg_api_rejects` with the raw JSON and the error.
- **Load:** good records go to `stg_orders` / `stg_customers`. **Orders are upserted** (`INSERT ... ON CONFLICT DO UPDATE`, one row per order). **Customers are insert-only**: a customer's key is `customer_id + updated_at`, so every new version (for example a new city) is a new row and the old versions stay. A version that is already there is skipped (`ON CONFLICT DO NOTHING`).
- **Checkpoint after every page:** each page of 500 records is checked, loaded and saved in its own transaction, and the watermark moves after it. If a run stops on page 30, pages 1 to 29 stay saved and the next run continues from the saved watermark.
- **Watermark:** the last `updated_at` that was loaded is stored in `etl_control`. Each run pulls only records updated after it. It never moves backwards. After a page that is not the last, it is set 1 second back, because records with the same `updated_at` can still wait on the next page. They may be loaded twice, which is safe because of the upsert. After the last page it is exact, so the next run extracts 0.
- **Run log:** every run writes one row per source in `etl_run_log` (start, end, extracted, loaded, rejected, status). The status is `success`, `failed` (nothing was saved) or `partial` (some pages were saved before it stopped).
- **Schema change:** a new field such as `channel` does not break the load. It is optional in the model, and any unknown field stays in the raw files. A new field only reaches the tables when a column is added for it.

## Analytics
| Table | Content |
|---|---|
| `dim_customer` | one row per customer, the latest version from `customers` |
| `fact_orders` | one row per order with customer_id, store_id, item_id, channel, status, quantity, item_price and total_amount (quantity x price) |

- It is incremental: each table has its own watermark in `etl_control` (`analytics_dim_customer`, `analytics_fact_orders`). A run only reads rows with a newer `updated_at` and upserts them.
- An order that comes back with changes replaces its old row. Running it twice does not duplicate rows.

## Notes
- The API orders carry their own store_id and item data. There is no store or item dimension here, because that data belongs to the file pipeline.
- Not covered yet: other cleaning (for example trimming spaces in names and emails, one phone number format).

--->. psql retailco -c "TRUNCATE etl_control, etl_run_log, stg_api_rejects, stg_orders, orders, stg_customers, customers, dim_customer, fact_orders RESTART IDENTITY;"


## To get the token access

--->. curl -s -X POST http://localhost:8000/token -d "grant_type=client_credentials&client_id=demo-client&client_secret=demo-secret"

--->. curl -s -H "Authorization: Bearer token yours "http://localhost:8000/orders?page=1&page_size=3"

## TO check the data in the database 

--->  psql retailco -c "select * from orders limit 10;"
---> psql retailco -c "select * from customers limit 10;"
---> psql retailco -c "select * from fact_orders limit 10;"
---> psql retailco -c "select * from dim_customer limit 10;"
---> psql retailco -c "SELECT customer_id, city_name, updated_at FROM customers WHERE customer_id IN (SELECT customer_id FROM customers GROUP BY customer_id HAVING COUNT(*) > 1 LIMIT 3) ORDER BY customer_id, updated_at;"   # customers with more than one version


curl -X POST http://localhost:8000/admin/simulate        # 100 new orders, 200 orders changed, 50 customers move to a new city (a new version row)
curl -X POST http://localhost:8000/admin/add_channel     # 50 orders get the new field channel
curl -X POST http://localhost:8000/admin/schema_change   # extra and missing fields


cd ~/Desktop/Data_Engineering_Assignment/retailco_etl