"""Small helpers shared by the Silver and Gold scripts."""
from delta.tables import DeltaTable
from pyspark.sql import Window
from pyspark.sql.functions import (col, trim, upper, when, lit, row_number, current_timestamp,
                                   to_json, struct, sha2, concat_ws)

# Different spellings of a country -> one standard code
COUNTRY_FIXES = {
    "IND": "IN", "INDIA": "IN",
    "ARE": "AE", "UAE": "AE", "UNITED ARAB EMIRATES": "AE",
    "SAU": "SA", "KSA": "SA", "SAUDI ARABIA": "SA",
}
GOOD_COUNTRIES = ["IN", "AE", "SA"]


def trim_text_columns(df, names):
    """Trim the spaces. Empty text becomes null."""
    for name in names:
        trimmed = trim(col(name))
        df = df.withColumn(name, when(trimmed == "", None).otherwise(trimmed))
    return df


def fix_country_codes(df, name):
    """' uae ' / 'India' / 'ksa'  ->  'AE' / 'IN' / 'SA'."""
    df = df.withColumn(name, upper(col(name)))
    return df.replace(COUNTRY_FIXES, subset=[name])


def split_good_and_bad(df, key_columns, reason_column):
    """Used for the small master tables. Returns (good_rows, bad_rows).

    Steps: 1) corrupt rows are bad  2) rows with an empty key are bad
           3) same key twice? newest ingest_ts wins   4) rows that break a rule are bad
    reason_column = a when(...).when(...) chain that gives the reject reason (null = row is fine).
    """
    corrupt = (df.where(col("_corrupt_record").isNotNull())
                 .withColumn("reject_reason", lit("corrupt record from bronze")))
    df = df.where(col("_corrupt_record").isNull())

    no_key = lit(False)
    for name in key_columns:
        no_key = no_key | col(name).isNull()
    missing_key = df.where(no_key).withColumn("reject_reason", lit("key column is missing"))
    df = df.where(~no_key)

    newest_first = (Window.partitionBy(*key_columns)
                          .orderBy(col("ingest_ts").desc(), col("batch_id").desc()))
    df = df.withColumn("row_num", row_number().over(newest_first))
    df = df.where(col("row_num") == 1).drop("row_num")

    df = df.withColumn("reject_reason", reason_column)
    good = df.where(col("reject_reason").isNull()).drop("reject_reason")
    failed = df.where(col("reject_reason").isNotNull())

    bad = corrupt.unionByName(missing_key).unionByName(failed)
    return good, bad


def build_rejects(bad_rows, dataset, key_columns, raw_columns):
    """Put bad rows into the silver_rejects layout."""
    rejects = bad_rows.select(
        lit(dataset).alias("dataset"),
        concat_ws("|", *key_columns).alias("record_key"),
        "reject_reason",
        to_json(struct(*raw_columns)).alias("raw_row"),
        col("_corrupt_record").alias("corrupt_record"),
        "source_file", "batch_id", "ingest_ts",
        current_timestamp().alias("rejected_at"),
    )
    # reject_key = fingerprint of the bad row, so a re-run updates it instead of adding it again
    rejects = rejects.withColumn(
        "reject_key",
        sha2(concat_ws("||", "dataset", "reject_reason", "batch_id", "raw_row", "corrupt_record"), 256))
    return rejects.dropDuplicates(["reject_key"])


def save_with_merge(spark, new_rows, path, join_columns, only_if_newer=True, partition_column=None):
    """First run: create the table. Next runs: MERGE INTO (update old rows, insert new rows).

    FEW FILES:
      - partition_column given -> repartition by it, so each partition gets ONE file per write.
      - no partition_column    -> table must be small, so we write ONE file.
    """
    if partition_column:
        new_rows = new_rows.repartition(partition_column)
    else:
        new_rows = new_rows.coalesce(1)

    if not DeltaTable.isDeltaTable(spark, path):
        writer = new_rows.write.format("delta").mode("overwrite")
        if partition_column:
            writer = writer.partitionBy(partition_column)
        writer.save(path)
        return "table created"

    new_rows.createOrReplaceTempView("new_rows")
    columns = ([partition_column] if partition_column else []) + join_columns
    join_condition = " AND ".join(f"t.{c} = s.{c}" for c in columns)
    update_if = "AND s.ingest_ts >= t.ingest_ts" if only_if_newer else ""
    spark.sql(f"""
        MERGE INTO delta.`{path}` AS t
        USING new_rows AS s
        ON {join_condition}
        WHEN MATCHED {update_if} THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)
    return "merged"


def compact_files(spark, path):
    """Glue small files together (Delta OPTIMIZE). MERGE can leave small files behind."""
    DeltaTable.forPath(spark, path).optimize().executeCompaction()
