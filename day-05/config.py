"""Settings shared by all pipeline scripts."""
import os

# "local" = Delta tables go to a folder on your Mac
# "minio" = Delta tables go to MinIO (S3 style storage)
STORAGE = os.environ.get("PIPELINE_STORAGE", "minio")

HERE = os.path.dirname(os.path.abspath(__file__))
RAW_DIR = os.path.join(HERE, "output")        # files made by generate_retail_data.py

if STORAGE == "local":
    LAKE = os.path.join(HERE, "lakehouse")
else:
    LAKE = "s3a://lakehouse"

BRONZE = LAKE + "/bronze"
SILVER = LAKE + "/silver"
GOLD = LAKE + "/gold"

# Only used when STORAGE = "minio". Change them here, or set the same names as environment variables.
MINIO_ENDPOINT = os.environ.get("MINIO_ENDPOINT", "http://localhost:9000")
MINIO_ACCESS_KEY = os.environ.get("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.environ.get("MINIO_SECRET_KEY", "minioadmin123")
MINIO_BUCKET = "lakehouse"
