#!/bin/bash
# One-time setup for the dbt project. Run from day-07/retailco_dbt:  bash setup.sh
# Needs Python 3.12 and the Day 5 files in ../../day-05/output (see the README).
set -e
python3.12 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
python3 prepare_jsonl.py
dbt debug
dbt run-operation load_raw
dbt seed
dbt build
echo "Done. Next time: source venv/bin/activate"
