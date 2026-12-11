# Delta Lake vs Apache Iceberg vs Apache Hudi

All three keep data in Parquet files and add a metadata layer for transactions, updates and time travel.

| | Delta Lake | Apache Iceberg | Apache Hudi |
|---|---|---|---|
| Built for | Reliable batch and streaming tables on Spark (Databricks) | Huge analytic tables shared by many engines | Mutation-heavy ingestion: upserts, deletes, CDC |
| Metadata | `_delta_log` (JSON and checkpoints) | Metadata files, manifest lists, manifests | Commit timeline and a metadata table with indexes |
| Updates and deletes | `MERGE INTO`, deletion vectors | Delete files (merge-on-read); v3 deletion vectors | Copy-on-write or merge-on-read tables; upsert is the default write; record-level index finds a key without a table scan |
| Time travel | `VERSION AS OF`, `RESTORE` | Snapshots, `VERSION AS OF`, rollback | Time travel and incremental queries by commit time |
| Partition change | Liquid clustering (Databricks) or rewrite | Metadata-only partition evolution | Not its strength |
| Engines | Best on Spark and Databricks | Widest: Spark, Trino, Flink, Snowflake | Spark, Flink, Trino |
| Housekeeping | `OPTIMIZE`, `VACUUM` | `rewrite_data_files`, `expire_snapshots` | Compaction, clustering, cleaning |
| Other formats | UniForm: Iceberg readers can read Delta tables | Native | Version 1.1 has a pluggable table format framework; Apache XTable translates metadata |

**Same problems in all three.** Tiny files, a slow Gold job and skew on `store_id` do not depend on the format. Every format needs compaction and clean-up, and the fixes (AQE, broadcast, salting) are the same.

**Recommendation for RetailCo: stay on Delta Lake.**
- The pipeline already uses `MERGE INTO`, `OPTIMIZE` and the Delta history, and there is one engine (Spark).
- The data is daily batch files with small store changes, not a high-volume change stream, so Hudi's strengths are not needed.
- A move to Iceberg would be a rewrite with no gain for the three problems of this task.

**Choose another format when:**
- **Iceberg:** several engines (Trino, Snowflake, Flink) must read the same tables, or a vendor-neutral catalog is needed. Try UniForm on one Gold table first.
- **Hudi:** the source becomes a large stream of changes that needs frequent upserts and deletes.

**Care with sources.** Benchmarks differ by version, and the Hudi comparison articles are written by the Hudi project. Test on your own data before moving.

Sources: [Delta UniForm docs](https://docs.delta.io/delta-uniform/) · [Iceberg vs Delta Lake (Airbyte)](https://airbyte.com/learn/iceberg-vs-delta-lake) · [Hudi vs Iceberg for CDC workloads](https://hudi.apache.org/blog/2026/08/06/hudi-vs-iceberg-for-cdc-workloads) · [Hudi vs Delta Lake for write-heavy workloads](https://hudi.apache.org/blog/2026/08/12/hudi-vs-delta-lake-for-write-heavy-workloads) · [Hudi 1.1 release](https://hudi.apache.org/blog/2025/11/25/apache-hudi-release-1-1-announcement)
