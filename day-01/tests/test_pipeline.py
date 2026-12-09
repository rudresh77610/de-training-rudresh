# 5 simple tests for validation, cleaning and the idempotent re-run.
# Run from the project folder:   python3 -m pytest tests -v
# Each test works in its own temporary folder, so the real data is never touched.

# python3 -m pytest tests -v

import os
import shutil
import subprocess
import sys
from datetime import datetime, timedelta

import pandas as pd
import pytest

day_folder = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
sales_columns = ["order_id", "order_date", "quantity", "country_code", "store_id",
                 "item_id", "item_type", "item_category", "item_price"]


# ---- Helpers ----
def make_project(folder):
    # copy only the code and the config into the temporary folder
    for layer in ["ingest", "validate", "transform"]:
        os.makedirs(os.path.join(folder, layer))
        shutil.copy(os.path.join(day_folder, layer, layer + ".py"), os.path.join(folder, layer))
    shutil.copy(os.path.join(day_folder, "config.yaml"), folder)
    os.makedirs(os.path.join(folder, "data"))


def run_layer(folder, layer):
    result = subprocess.run([sys.executable, os.path.join(folder, layer, layer + ".py")],
                            capture_output=True, text=True)
    assert result.returncode == 0, result.stdout + result.stderr
    return result.stdout


def sale(order_id, order_date="2026-12-01", quantity="2", country="IN", store="S1"):
    return [order_id, order_date, quantity, country, store, "I1", "Snack", "Food", "10.5"]


def run_ingest_and_validate(folder, sales_rows):
    pd.DataFrame(sales_rows, columns=sales_columns).to_csv(
        os.path.join(folder, "data", "sales_orders_20261201.csv"), index=False)
    pd.DataFrame([["S1", "IN", "Pune"], ["S2", "AE", "Dubai"]],
                 columns=["store_id", "country_code", "city_name"]).to_excel(
        os.path.join(folder, "data", "store_master.xlsx"), index=False)
    run_layer(folder, "ingest")
    run_layer(folder, "validate")
    valid = pd.read_csv(os.path.join(folder, "validate", "validated_data", "sales_orders_20261201.csv"),
                        dtype=str, keep_default_na=False)
    rejected = pd.read_csv(os.path.join(folder, "validate", "rejected", "rejected_rows.csv"),
                           dtype=str, keep_default_na=False)
    return valid, rejected


def reason_of(rejected, order_id):
    return rejected[rejected["order_id"] == order_id].iloc[0]["reject_reason"]


# ---- Tests ----
def test_good_rows_are_valid(tmp_path):
    make_project(str(tmp_path))
    valid, rejected = run_ingest_and_validate(str(tmp_path), [sale("O1"), sale("O2", country="AE", store="S2")])
    assert sorted(valid["order_id"]) == ["O1", "O2"]
    assert len(rejected) == 0


def test_bad_rows_are_rejected_with_a_reason(tmp_path):
    make_project(str(tmp_path))
    future = (datetime.now() + timedelta(days=30)).strftime("%Y-%m-%d")
    rows = [sale("O1"), sale("O2", quantity="0"), sale("O3", country="XX"),
            sale("O4", store="S99"), sale("O5", order_date=future)]
    valid, rejected = run_ingest_and_validate(str(tmp_path), rows)
    assert list(valid["order_id"]) == ["O1"]
    assert reason_of(rejected, "O2") == "quantity not above 0"
    assert reason_of(rejected, "O3") == "invalid country_code"
    assert reason_of(rejected, "O4") == "store_id not in store master"
    assert reason_of(rejected, "O5") == "order_date in the future"


def test_rerun_does_not_duplicate_anything(tmp_path):
    folder = str(tmp_path)
    make_project(folder)
    rows = [sale("O1"), sale("O2", quantity="0")]
    valid1, rejected1 = run_ingest_and_validate(folder, rows)

    # run both layers again with the same files
    ingest_output = run_layer(folder, "ingest")
    validate_output = run_layer(folder, "validate")
    valid2 = pd.read_csv(os.path.join(folder, "validate", "validated_data", "sales_orders_20261201.csv"))
    rejected2 = pd.read_csv(os.path.join(folder, "validate", "rejected", "rejected_rows.csv"))

    assert "Skipped (already done)" in ingest_output
    assert "Skipped (already done)" in validate_output
    assert len(valid2) == len(valid1) == 1
    assert len(rejected2) == len(rejected1) == 1


def test_valid_plus_rejected_equals_input(tmp_path):
    make_project(str(tmp_path))
    rows = [sale("O1"), sale("O2", quantity="0"), sale("O3", country="XX")]
    valid, rejected = run_ingest_and_validate(str(tmp_path), rows)
    assert len(valid) + len(rejected) == len(rows)


def test_cleaning_trims_spaces_and_fixes_types(tmp_path):
    pytest.importorskip("pyarrow")    # the Parquet file needs pyarrow
    folder = str(tmp_path)
    make_project(folder)
    # the transform layer reads these two files, so we write them directly
    os.makedirs(os.path.join(folder, "validate", "validated_data"))
    rows = [sale("O1", country=" in ", store=" S1 ") + ["run_a", "run_b"]]
    pd.DataFrame(rows, columns=sales_columns + ["ingest_run_id", "run_id"]).to_csv(
        os.path.join(folder, "validate", "validated_data", "sales_orders_20261201.csv"), index=False)
    os.makedirs(os.path.join(folder, "ingest", "ingested_data"))
    pd.DataFrame([["S1", "IN", "Pune", "run_x"]], columns=["store_id", "country_code", "city_name", "run_id"]).to_csv(
        os.path.join(folder, "ingest", "ingested_data", "store_master.csv"), index=False)

    run_layer(folder, "transform")

    result = pd.read_parquet(os.path.join(folder, "output", "clean", "country=IN", "dt=20261201", "sales.parquet"))
    assert result.iloc[0]["country_code"] == "IN"
    assert result.iloc[0]["store_id"] == "S1"
    assert result.iloc[0]["city_name"] == "Pune"
    assert result.iloc[0]["quantity"] == 2
    assert result.iloc[0]["item_price"] == 10.5


def test_clean_files_are_split_by_country_and_date(tmp_path):
    pytest.importorskip("pyarrow")    # the Parquet file needs pyarrow
    folder = str(tmp_path)
    make_project(folder)
    os.makedirs(os.path.join(folder, "validate", "validated_data"))
    rows = [sale("O1", country="IN", store="S1") + ["run_a", "run_b"],
            sale("O2", country="AE", store="S2") + ["run_a", "run_b"],
            sale("O3", country="IN", store="S1") + ["run_a", "run_b"]]
    pd.DataFrame(rows, columns=sales_columns + ["ingest_run_id", "run_id"]).to_csv(
        os.path.join(folder, "validate", "validated_data", "sales_orders_20261201.csv"), index=False)
    os.makedirs(os.path.join(folder, "ingest", "ingested_data"))
    pd.DataFrame([["S1", "IN", "Pune", "run_x"], ["S2", "AE", "Dubai", "run_x"]],
                 columns=["store_id", "country_code", "city_name", "run_id"]).to_csv(
        os.path.join(folder, "ingest", "ingested_data", "store_master.csv"), index=False)

    run_layer(folder, "transform")

    clean = os.path.join(folder, "output", "clean")
    india = pd.read_parquet(os.path.join(clean, "country=IN", "dt=20261201", "sales.parquet"))
    dubai = pd.read_parquet(os.path.join(clean, "country=AE", "dt=20261201", "sales.parquet"))
    assert len(india) == 2
    assert len(dubai) == 1
    assert not os.path.exists(os.path.join(clean, "country=SA"))
