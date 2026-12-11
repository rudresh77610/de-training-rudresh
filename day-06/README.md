# Day 6: Gold job speed, tiny files, skew and Iceberg vs Delta

The Day 5 Gold job is slow, the lake has many tiny files, and 5 stores produce 60% of the sales. This folder holds the tuned code, the performance report and the format comparison. `day-05` is not changed: everything here is new.

## Deliverables
| Deliverable | File |
|---|---|
| Tuned code | `gold_build_tuned.py` (tuned Gold job), `compact_lake.py` (tiny files), `broadcast_join_demo.py`, `skew_join_fix.py`, `tuning_demo.py` |
| Performance report with Spark UI screenshots (before and after) | `PERFORMANCE.md` and the folder `screenshots/` |
| Delta vs Iceberg vs Hudi, one page | `COMPARISON.md` |
| Iceberg hands-on (snapshots, partition evolution) | `iceberg_silver.py` |
| This README | `README.md` |

## Before you start (fresh clone)
1. Day 5 must be set up and built: Python 3.12 venv in `day-05` (`pip install -r requirements.txt`), MinIO running with the bucket created, `generate_retail_data.py`, then Bronze, Silver and Gold (see `day-05/README.md`).
2. Java 17 or 11 must be installed (PySpark needs it): `java -version`.
3. Day 6 uses the Day 5 venv. `iceberg_silver.py` also needs internet once, to download the Iceberg jar.
4. Change the venv path below if your folders are somewhere else.

## Quick start
Use the day-05 venv, with MinIO running and Silver built. Run from this folder.
```
source ../day-05/venv/bin/activate
python3 generate_skewed_data.py           # the skewed test file (once)

python3 check_lake_files.py before        # 1. files before
python3 baseline_gold.py pause            # 2. original Gold job (screenshots "before", then Enter)
python3 baseline_gold.py tuned pause      # 3. tuned Gold job (screenshots "after", then Enter)
python3 compact_lake.py                   # 4. glue the small files
python3 check_lake_files.py after         # 5. files after
python3 skew_join_fix.py --pause          # 6. skew: straggler, AQE, salting
python3 make_performance_table.py         # 7. fills the result tables of PERFORMANCE.md
```
`baseline_gold.py` saves `baseline_gold.json` and `baseline_gold_tuned.json`, and `check_lake_files.py` saves `lake_files_before.json` and `lake_files_after.json`. Save the screenshots in `screenshots/` with the names listed in `PERFORMANCE.md`.

## What the tuned job changes
Adaptive Query Execution on (merges tiny shuffle partitions, splits skewed ones), about 64 MB per task, 64 shuffle partitions, only the 13 needed columns, Silver read once and kept in memory. It writes to `gold_tuned/` and checks that its numbers equal the original Gold tables.

---

## Skewed dataset (practice data)

A small order file where the data is NOT spread evenly.
5 store IDs (S010, S020, S030, S040, S050) hold exactly 60% of the rows. The other 95 stores share the remaining 40%.

| File | What it holds |
|---|---|
| `output/orders_skewed.csv` | 2,000,000 orders: order_id, order_date, store_id, customer_id, item_id, quantity, item_price |
| `output/store.csv` | 100 stores (small table, good for a broadcast join) |

## Make the data and check it
```
cd de-training-rudresh/day-06
python3 generate_skewed_data.py          # or: python3 generate_skewed_data.py 500000
python3 check_skew.py                    # shows rows per store and the top 5 share (60%)
```
The data is the same every time (fixed random seed). `output/` is not kept in git.

## Ideas to try in Spark (use the day-05 venv)
1. Group by `store_id` and look at the slow tasks in the Spark UI (http://localhost:4040).
2. Join `orders_skewed.csv` to `store.csv`: normal join, broadcast join, and AQE skew join.
3. Fix a skewed `groupBy` with salting.
## Gold job: too slow, tiny files, skew (all files here are new; day-05 is not changed)
Use the day-05 venv (`source ../day-05/venv/bin/activate`), with MinIO running.

| Step | Command | What it tells you |
|---|---|---|
| 1. Count files | `python3 check_lake_files.py` | files, size and average file size per table; marks SMALL FILES |
| 2. Check skew | `python3 check_silver_skew.py` | rows and USD per store and country in Silver |
| 3. Baseline | `python3 baseline_gold.py` | runtime, stages, tasks, shuffle, slowest task of the original Gold job |
| 4. Glue small files | `python3 compact_lake.py` | Delta OPTIMIZE on every table (`--vacuum` also deletes old files) |
| 5. Tuned Gold | `python3 baseline_gold.py tuned` | runs `gold_build_tuned.py` (writes `gold_tuned/`) and records the same numbers |

Compare `baseline_gold.md` with `baseline_gold_tuned.md`. The tuned job also checks that its tables give the same rows and totals as the original Gold tables.

## Iceberg copy of Silver: snapshots and partition evolution
```
python3 iceberg_silver.py            # needs internet once (downloads the Iceberg jar)
python3 iceberg_silver.py --fresh    # delete the Iceberg copy and run again
```
It writes Silver `order_lines` as an Iceberg table (`<lake>/iceberg/silver/order_lines`) in three loads, shows the snapshots and a time-travel count, adds `country_code` to the partitioning, loads the last month, and shows that old files keep the old partition spec while new files use the new one. The Delta table is only read.

## Broadcast join vs plain join (with explain)
```
python3 broadcast_join_demo.py
```
Joins Silver `order_lines` to `dim_store` and `dim_product`. A) without broadcast: SortMergeJoin with a shuffle on both sides. B) with `broadcast()`: BroadcastHashJoin, no shuffle of the big table. Prints both plans, the number of shuffles and the time. The one-line fix for `silver_orders.py` is in the file's header comment.

## Skew on a join: the straggler, AQE skew join and salting
```
python3 skew_join_fix.py            # add --pause to look at the Spark UI after each run
```
Runs the same orders-to-store_targets join three ways (plain, AQE skew join, salting) and prints the slowest task, the median task and their ratio for each. A bigger file shows it better: `python3 generate_skewed_data.py 10000000`.

## Tuning: shuffle partitions, repartition vs coalesce, Parquet pruning and pushdown
```
python3 tuning_demo.py
```
Part 1 runs one groupBy with 2, 8, 16, 200 and 1000 shuffle partitions (and 200 with AQE). Part 2 compares repartition and coalesce (partition sizes, the plan, and the coalesce(1) trap). Part 3 shows column pruning, predicate pushdown (sorted vs unsorted Parquet) and partition pruning, with the MB read in each case. The Parquet copies go to `output/parquet_demo/`.
