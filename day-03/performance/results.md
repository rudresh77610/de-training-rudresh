# Performance: EXPLAIN ANALYZE, one index, and what we found

Test data: schema `bench` in `retailco_database`, `clean_sales` with 2,000,000 rows (2025 and 2026, 3 countries,
100 stores, 22 items), made by `benchmark_setup.sql`. PostgreSQL 16, default settings, one small machine.
Times are the "Execution Time" of EXPLAIN ANALYZE, best of 3.

## 1. The two slowest queries and why

First round (view `v_sales_usd` looked up the currency rate once for every sales row):

| Query | Time |
|---|---|
| Q5 month-over-month growth | about 22,900 ms |
| Q3 top products, Q6 WTD/MTD/YTD | about 19,000 ms each |
| Q7 running total | about 16,000 ms |
| Q1 dedup | about 7,800 ms (most of it is printing 2M rows) |

The plan of Q5 (and Q3, Q6 which use the same view) showed the reason:
`Index Scan Backward using currency_rates_pkey ... loops=2000000`. That is 2 million small searches
(6 million buffer hits), about 16 seconds. The two slowest queries were Q5 and Q3 (Q6 was a close third),
and all of them lose their time in this one place.

## 2. What did NOT help (tested)

* A covering index on `currency_rates (currency_code, rate_date DESC) INCLUDE (usd_per_unit)`: 24,000 ms. No gain,
  because every search was already cheap. There were just 2 million of them.
* An index on `clean_sales (country_code, order_date) INCLUDE (...)`: 22,900 -> 19,200 ms (about 15%). It only removed
  a part of the sort.

## 3. The real fix (a rewrite, not an index)

The rate is now prepared once per currency and day (`views/v_daily_rates.sql`, about 2,190 rows) and joined with a
normal equality join (`views/v_sales_usd.sql`). Same results (all 21 checks in `tests/run_checks.py` pass).

| Query | Before | After |
|---|---|---|
| Q3 top products | about 19,000 ms | 4,000 ms |
| Q5 month-over-month | 22,900 ms | 6,000 ms |
| Q6 WTD/MTD/YTD | about 19,000 ms | 5,200 ms |
| Q7 running total | about 16,000 ms | 2,900 ms |
| Q1 dedup | not changed by the view | 2,700 ms |

## 4. The one index

After the rewrite, the five big queries read EVERY row and group or sort them. We tested these indexes on them
and none gave a gain (all within the noise, 2,700 to 6,000 ms either way):
`(country_code, order_date) INCLUDE (...)` and `(order_id, item_id, updated_at DESC, run_id DESC)`.
PostgreSQL reads 2 million rows in about 0.2 seconds, so an index cannot help a query that needs all of them.
That is the honest result.

An index helps when a query needs a SMALL part of the table. For example a dashboard that shows one store for one
month (`selective_query.sql`). The index we add is in `add_index.sql`:

```
CREATE INDEX idx_clean_sales_store_date ON clean_sales (store_id, order_date) INCLUDE (country_code, quantity, item_price);
```

| Query: one store, one month, from `v_sales_usd` | Execution time |
|---|---|
| Before the index | 125 ms |
| After the index | 20 ms (about 6 times faster) |

## 5. How to repeat it

```
psql -d retailco_database -f performance/benchmark_setup.sql
python3 performance/run_benchmark.py                       # times of the five big queries
# for any query: put EXPLAIN (ANALYZE, BUFFERS) in front of it in psql (after SET search_path TO bench;)
psql -d retailco_database -f performance/selective_query.sql     # before
psql -d retailco_database -f performance/add_index.sql
psql -d retailco_database -f performance/selective_query.sql     # after
```
Your numbers will differ with your machine, but the pattern (2 million searches vs one join) stays the same.
