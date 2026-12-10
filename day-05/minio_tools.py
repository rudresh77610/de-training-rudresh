"""
  python3 minio_tools.py create    # make the bucket (safe to run twice)
  python3 minio_tools.py list      # show the Delta files saved in MinIO
  python3 minio_tools.py delete silver/order_lines   # delete one table (everything under that folder)
"""
import sys
import boto3
import config

s3 = boto3.client(
    "s3",
    endpoint_url=config.MINIO_ENDPOINT,
    aws_access_key_id=config.MINIO_ACCESS_KEY,
    aws_secret_access_key=config.MINIO_SECRET_KEY,
)


def create():
    names = [b["Name"] for b in s3.list_buckets()["Buckets"]]
    if config.MINIO_BUCKET in names:
        print("Bucket already exists:", config.MINIO_BUCKET)
    else:
        s3.create_bucket(Bucket=config.MINIO_BUCKET)
        print("Bucket created:", config.MINIO_BUCKET)


def list_files():
    """Count files per table folder (bronze/<table>)."""
    counts = {}
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=config.MINIO_BUCKET):
        for obj in page.get("Contents", []):
            parts = obj["Key"].split("/")
            table = "/".join(parts[:2])               # example: bronze/gulf_orders
            counts[table] = counts.get(table, 0) + 1
    if not counts:
        print("Bucket is empty.")
    for table, n in sorted(counts.items()):
        print(f"{table:35s} {n} files")


def delete(prefix):
    """Delete every file under a folder, for example silver/order_lines."""
    if prefix.split("/")[0] not in ("bronze", "silver", "gold") or "/" not in prefix.strip("/"):
        print("For safety, give a table folder like silver/order_lines")
        return
    prefix = prefix.strip("/") + "/"
    total = 0
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=config.MINIO_BUCKET, Prefix=prefix):
        keys = [{"Key": obj["Key"]} for obj in page.get("Contents", [])]
        if keys:
            s3.delete_objects(Bucket=config.MINIO_BUCKET, Delete={"Objects": keys})
            total += len(keys)
    print(f"Deleted {total} files under {prefix}")


if __name__ == "__main__":
    action = sys.argv[1] if len(sys.argv) > 1 else ""
    if action == "create":
        create()
    elif action == "list":
        list_files()
    elif action == "delete" and len(sys.argv) > 2:
        delete(sys.argv[2])
    else:
        print(__doc__)
