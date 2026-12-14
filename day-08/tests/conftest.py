# Settings that must be in place BEFORE Airflow is imported.
import os
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
DAY08 = os.path.abspath(os.path.join(HERE, ".."))

os.environ.setdefault("AIRFLOW_HOME", tempfile.mkdtemp(prefix="airflow_test_"))
os.environ.setdefault("AIRFLOW__CORE__LOAD_EXAMPLES", "False")
os.environ.setdefault("HOST_REPO_DIR", "/host/de-training-rudresh")
sys.path.insert(0, DAY08)
