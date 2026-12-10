"""One place to create the Spark session (local mode + Delta, optional MinIO)."""
from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip
import config


def get_spark(app_name="retail_pipeline"):
    builder = (
        SparkSession.builder.master("local[*]")
        .appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.driver.memory", "6g")
        .config("spark.sql.shuffle.partitions", "16")
    )

    extra_packages = []
    if config.STORAGE == "minio":
        builder = (
            builder
            .config("spark.hadoop.fs.s3a.endpoint", config.MINIO_ENDPOINT)
            .config("spark.hadoop.fs.s3a.access.key", config.MINIO_ACCESS_KEY)
            .config("spark.hadoop.fs.s3a.secret.key", config.MINIO_SECRET_KEY)
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
            .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        )
        extra_packages = ["org.apache.hadoop:hadoop-aws:3.3.4"]

    spark = configure_spark_with_delta_pip(builder, extra_packages=extra_packages).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
