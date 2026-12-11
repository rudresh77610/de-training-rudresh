# Performance report: Gold job, tiny files and skew (Day 6)

**Status:** the code and this report are ready. The numbers and the Spark UI screenshots are added after the runs (see section 7).

## 1. Problem
- The Day 5 Gold job takes too long.
- The lake holds many tiny files.
- RetailCo's top 5 stores produce 60% of all sales, so keys and joins on `store_id` are skewed.

## 2. Setup
| Item | Value |
|---|---|
| Machine | MacBook, Spark 3.5.3 in local mode (`local[*]`), 6 GB driver |
| Lake | Delta Lake 3.2.1 on MinIO |
| Data | Silver `order_lines`: 10,498,470 lines. Skew test file: 2,000,000 orders where 5 of 100 stores hold 60% |
| Original job | `day-05/gold/gold_build.py` (not changed). `spark.sql.shuffle.partitions` = 16 |

## 3. What was changed
| Problem | Change | File |
|---|---|---|
| Gold job too slow | Adaptive Query Execution on (merges small shuffle partitions, splits skewed ones), about 64 MB per task, 64 shuffle partitions; reads only the 13 columns Gold needs (of 38); reads Silver once and keeps it (`persist`) instead of three times | `gold_build_tuned.py` |
| Tiny files | Delta `OPTIMIZE` glues small files into big ones. `VACUUM` removes the old files later | `compact_lake.py` |
| Join with small store and product tables | `broadcast()` gives a broadcast hash join with no shuffle of the big table (checked with `explain()`) | `broadcast_join_demo.py` |
| Skew on `store_id` | A) plain join, B) AQE skew join, C) salting. Compared with the slowest task and the median task | `skew_join_fix.py` |
| Shuffle size, repartition and coalesce, Parquet | Shuffle partitions 2 to 1000, repartition vs coalesce, column pruning and predicate pushdown | `tuning_demo.py` |
| Delta, Iceberg or Hudi | One-page comparison | `COMPARISON.md` |

The tuned job writes to `gold_tuned/` and checks that it gives the same rows and totals as the original Gold tables, so a faster job is not a different job.

## 4. How the numbers are measured
`baseline_gold.py` runs the Gold job and, just before Spark stops, reads the numbers from Spark's own web API: the same numbers as the Spark UI. `check_lake_files.py` reads the Delta log. Both save a JSON file, and `make_performance_table.py` writes the tables below.

## 5. Results
<!-- RESULTS:START -->

Not filled yet. Run the steps in section 7, then `python3 make_performance_table.py`.

<!-- RESULTS:END -->

**Skewed join** (`skew_join_fix.py` prints this table; copy it here)

| Run | Seconds | Median task (s) | Slowest task (s) | Ratio |
|---|---|---|---|---|
| A) plain sort-merge join | | | | |
| B) AQE skew join | | | | |
| C) salting | | | | |

## 6. Spark UI screenshots
Take them while the job is paused at the end (`baseline_gold.py pause`), at http://localhost:4040. Save them in the folder `screenshots/` with these names.

**Before: original Gold job**

| Screenshot | What it shows |
|---|---|
| `screenshots/before_jobs.png` | Jobs tab: the number of jobs and their durations |
| `screenshots/before_stages.png` | Stages tab: tasks, shuffle read and shuffle write of each stage |
| `screenshots/before_sql_plan.png` | SQL tab: the plan, with the `Exchange` boxes (shuffles) |

![Before: Jobs tab](screenshots/before_jobs.png)
![Before: Stages tab](screenshots/before_stages.png)
![Before: SQL plan](screenshots/before_sql_plan.png)

**After: tuned Gold job**

| Screenshot | What it shows |
|---|---|
| `screenshots/after_jobs.png` | Jobs tab: fewer jobs, shorter |
| `screenshots/after_stages.png` | Stages tab: fewer tasks, less shuffle |
| `screenshots/after_sql_plan.png` | SQL tab: the plan, with `AQEShuffleRead` (merged partitions) |

![After: Jobs tab](screenshots/after_jobs.png)
![After: Stages tab](screenshots/after_stages.png)
![After: SQL plan](screenshots/after_sql_plan.png)

**Skew: the straggler and the fixes** (`skew_join_fix.py --pause`). Open the Stages tab, click the join stage, and look at Summary Metrics (median against max) and the Event Timeline.

| Screenshot | What it shows |
|---|---|
| `screenshots/skew_a_straggler.png` | Run A: the maximum task is many times the median |
| `screenshots/skew_b_aqe.png` | Run B: AQE split the big partitions |
| `screenshots/skew_c_salting.png` | Run C: the tasks have about the same size |

![Skew A: straggler](screenshots/skew_a_straggler.png)
![Skew B: AQE skew join](screenshots/skew_b_aqe.png)
![Skew C: salting](screenshots/skew_c_salting.png)

## 7. Steps to produce the numbers
Run from the `day-06` folder with the day-05 venv active and MinIO running.
```
python3 check_lake_files.py before        # files before
python3 baseline_gold.py pause            # original Gold job; take the "before" screenshots, press Enter
python3 baseline_gold.py tuned pause      # tuned Gold job; take the "after" screenshots, press Enter
python3 compact_lake.py                   # glue the small files
python3 check_lake_files.py after         # files after (includes the tuned Gold tables)
python3 skew_join_fix.py --pause          # skew: take the three screenshots
python3 make_performance_table.py         # fills section 5
```
Run each job twice and use the second run: the first run also warms the file cache, which makes it slower.

## 8. Conclusions
To be written after the runs. Fill in: how much faster the tuned Gold job is, how many files were removed, how the straggler ratio changed, and which of AQE and salting worked better.

## 9. Limits
- One machine in local mode: the shuffle is cheaper than on a cluster, so the gains on a cluster can be different.
- The skew demo uses lowered AQE thresholds (the test file is small). The default thresholds would not trigger on it.
- The Gold job has no join, so join skew applies to Silver's joins, not to Gold.
- `daily_sales` also groups by `order_date`, which splits a hot store into about 90 groups, so it is less skewed than a group by `store_id` alone.
- Part of the file count of MinIO comes from MinIO itself (each object is a folder); only the Delta file count is used here.
