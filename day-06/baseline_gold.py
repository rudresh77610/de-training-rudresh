"""Record a BASELINE for the Gold job (day-05/gold/gold_build.py) without changing it.

It runs the Gold job, and just before Spark stops it reads the numbers from Spark's own
web API (the same numbers you see in the Spark UI). It records:
  1. runtime                          (wall clock, in seconds)
  2. number of jobs, stages and tasks
  3. shuffle read and shuffle write   (total, in MB)
  4. the largest task duration        (and which stage it was in)

Run it from the day-06 folder, with the day-05 venv active and MinIO running:
  source ../day-05/venv/bin/activate
  python3 baseline_gold.py            # the original Gold job
  python3 baseline_gold.py tuned      # the tuned Gold job (gold_build_tuned.py)
  python3 baseline_gold.py pause      # wait at the end, so you can take Spark UI screenshots
  python3 baseline_gold.py tuned pause

The result is printed and also saved to baseline_gold.json / .md (or baseline_gold_tuned.json / .md).
Run it again after a fix (salting, broadcast, AQE ...) and compare the two files.
"""
import json
import os
import runpy
import sys
import time
import urllib.request
from datetime import datetime

from pyspark.sql import SparkSession

HERE = os.path.dirname(os.path.abspath(__file__))
DAY05 = os.path.join(HERE, "..", "day-05")

# "python3 baseline_gold.py"        -> the original Gold job (day-05/gold/gold_build.py)
# "python3 baseline_gold.py tuned"  -> the tuned job (day-06/gold_build_tuned.py)
TUNED = "tuned" in sys.argv[1:]
PAUSE = "pause" in sys.argv[1:]     # keep the Spark UI open until you press Enter (for screenshots)
GOLD_SCRIPT = os.path.join(HERE, "gold_build_tuned.py") if TUNED else os.path.join(DAY05, "gold", "gold_build.py")
NAME = "gold_tuned" if TUNED else "gold"


def get_json(url):
    with urllib.request.urlopen(url, timeout=30) as response:
        return json.loads(response.read().decode())


def read_spark_numbers(spark):
    """Ask the Spark web API for jobs, stages and tasks of this run."""
    api = spark.sparkContext.uiWebUrl + "/api/v1/applications/" + spark.sparkContext.applicationId

    jobs = get_json(api + "/jobs")
    stages = get_json(api + "/stages")

    done = [s for s in stages if s["status"] == "COMPLETE"]       # stages that really ran
    skipped = [s for s in stages if s["status"] == "SKIPPED"]     # stages Spark reused from an earlier job

    # the slowest task of every stage that ran, then the slowest of all
    largest = {"duration_ms": 0, "stage_id": None, "task_id": None}
    for stage in done:
        url = "%s/stages/%d/%d/taskList?length=1&sortBy=-runtime" % (api, stage["stageId"], stage["attemptId"])
        tasks = get_json(url)
        if tasks and tasks[0].get("duration", 0) > largest["duration_ms"]:
            largest = {"duration_ms": tasks[0]["duration"], "stage_id": stage["stageId"],
                       "task_id": tasks[0]["taskId"]}

    return {
        "jobs": len(jobs),
        "stages_run": len(done),
        "stages_skipped": len(skipped),
        "tasks_run": sum(s["numCompleteTasks"] for s in done),
        "tasks_failed": sum(s["numFailedTasks"] for s in done),
        "shuffle_read_mb": round(sum(s["shuffleReadBytes"] for s in done) / 1024 / 1024, 1),
        "shuffle_write_mb": round(sum(s["shuffleWriteBytes"] for s in done) / 1024 / 1024, 1),
        "largest_task_seconds": round(largest["duration_ms"] / 1000, 2),
        "largest_task_stage": largest["stage_id"],
        "largest_task_id": largest["task_id"],
    }


numbers = {}
original_stop = SparkSession.stop


def stop_after_reading(self):
    """gold_build.py ends with spark.stop(). Read the numbers first, then stop for real."""
    if not numbers:
        try:
            numbers.update(read_spark_numbers(self))
        except Exception as error:
            numbers["error"] = "could not read the Spark web API: " + str(error)
        if PAUSE:
            print()
            print("The Spark UI is open now: " + self.sparkContext.uiWebUrl)
            print("Take your screenshots (Jobs, Stages and SQL tabs).")
            input("Press Enter to stop Spark... ")
    original_stop(self)


SparkSession.stop = stop_after_reading

# run the Gold job exactly as it is (same folder, same imports)
sys.path.insert(0, DAY05)
os.chdir(DAY05)
started = time.perf_counter()
runpy.run_path(GOLD_SCRIPT, run_name="__main__")
numbers["runtime_seconds"] = round(time.perf_counter() - started, 1)
numbers["recorded_at"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

# ------------------------------------------------------------------
# Show it and save it
# ------------------------------------------------------------------
print()
print("======== GOLD BASELINE ========")
for name, value in numbers.items():
    print("%-22s %s" % (name, value))

with open(os.path.join(HERE, "baseline_%s.json" % NAME), "w") as f:
    json.dump(numbers, f, indent=2)

with open(os.path.join(HERE, "baseline_%s.md" % NAME), "w") as f:
    f.write("# %s job baseline (%s)\n\n| Metric | Value |\n|---|---|\n" % (NAME, numbers["recorded_at"]))
    for name, value in numbers.items():
        f.write("| %s | %s |\n" % (name, value))
print("\nsaved: baseline_%s.json, baseline_%s.md" % (NAME, NAME))
