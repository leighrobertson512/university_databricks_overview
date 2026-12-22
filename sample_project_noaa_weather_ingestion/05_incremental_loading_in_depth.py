# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# DBTITLE 1,Incremental Loading In Depth
# MAGIC %md
# MAGIC # Incremental Loading In Depth
# MAGIC
# MAGIC This notebook demonstrates incremental loading patterns using NOAA weather forecast data. We start by exploring the three main tables in the pipeline, then simulate multiple incremental loads via a configurable loop, and finally demonstrate how clustering column choice impacts query performance when finding the incremental loading watermark.

# COMMAND ----------

# MAGIC %sql 
# MAGIC SELECT *
# MAGIC FROM table_changes 
# MAGIC HWERE INCREMENTAL_COl >= "TIMESTAMP"

# COMMAND ----------

# DBTITLE 1,Bronze: zip_code
# MAGIC %sql
# MAGIC -- Bronze layer: ZIP code reference table with geographic coordinates
# MAGIC -- Primary key: post_code
# MAGIC SELECT * FROM leigh_robertson_fevm_catalog.bronze_noaa.zip_code LIMIT 10

# COMMAND ----------

# DBTITLE 1,Bronze: forecasts
# MAGIC %sql
# MAGIC -- Bronze layer: Raw NOAA forecast data per zip code
# MAGIC -- Each row is a forecast period for a given post_code and startTime
# MAGIC SELECT * FROM leigh_robertson_fevm_catalog.bronze_noaa.forecasts LIMIT 10

# COMMAND ----------

# DBTITLE 1,Silver: forecasts_expanded
# MAGIC %sql
# MAGIC -- Silver layer: Expanded forecasts with derived UTC and local date columns
# MAGIC -- This is a streaming table (SCD Type 1) that serves as the source for our incremental loads
# MAGIC SELECT * FROM leigh_robertson_fevm_catalog.silver_noaa.forecasts_expanded LIMIT 10

# COMMAND ----------

# DBTITLE 1,Simulating Incremental Loads
# MAGIC %md
# MAGIC ## Simulating Incremental Loads
# MAGIC
# MAGIC Two target tables receive data from the silver `forecasts_expanded` table:
# MAGIC
# MAGIC * **forecasts_expanded_v2** — clustered by `(post_code, startTime, forecastDateLocal, forecastDateUTC)`
# MAGIC * **forecasts_expanded_v3** — clustered by `(post_code, startTime, forecastDateLocal, audit_update_ts)`
# MAGIC
# MAGIC The key difference: **v2 does NOT include `audit_update_ts` in its clustering keys**, while **v3 does**. This matters for incremental loading, where `audit_update_ts` serves as the change-tracking watermark.
# MAGIC
# MAGIC The loop below runs `INSERT INTO` for both tables a configurable number of times, simulating multiple incremental load batches.

# COMMAND ----------

# DBTITLE 1,Incremental Load Loop
# # Set the number of incremental load iterations
# num_iterations = 10

# source_table = "leigh_robertson_fevm_catalog.silver_noaa.forecasts_expanded"
# v2_table = "leigh_robertson_fevm_catalog.silver_noaa.forecasts_expanded_v2"
# v3_table = "leigh_robertson_fevm_catalog.silver_noaa.forecasts_expanded_v3"

# for i in range(num_iterations):
#     print(f"--- Iteration {i + 1} of {num_iterations} ---")
    
#     # spark.sql(f"INSERT INTO {v2_table} SELECT * FROM {source_table}")
#     # print(f"  Inserted batch into {v2_table}")
    
#     spark.sql(f"INSERT INTO {v3_table} SELECT * FROM {source_table}")
#     print(f"  Inserted batch into {v3_table}")

# print(f"\nCompleted {num_iterations} incremental load iterations.")

# COMMAND ----------

# DBTITLE 1,Watermark & Clustering Impact
# MAGIC %md
# MAGIC ## Incremental Loading: The Watermark Query
# MAGIC
# MAGIC Incremental loading works by tracking a **watermark** — the maximum value of a change-tracking column (here, `audit_update_ts`). Each new load only pulls records where `audit_update_ts` is greater than the watermark.
# MAGIC
# MAGIC Finding the watermark is a simple query: `SELECT max(audit_update_ts) FROM <table>`. However, the performance of this query depends heavily on whether `audit_update_ts` is part of the table's **clustering columns**.
# MAGIC
# MAGIC * On **v2** (audit_update_ts NOT clustered): the engine must scan file statistics across the entire table — a **full table scan**.
# MAGIC * On **v3** (audit_update_ts clustered): liquid clustering organizes files by `audit_update_ts`, enabling **file pruning** so fewer files need to be examined.

# COMMAND ----------

# DBTITLE 1,v2 Clustering Keys
# MAGIC %sql -- Show clustering keys for v2 (audit_update_ts is NOT included)
# MAGIC SHOW CREATE TABLE leigh_robertson_fevm_catalog.silver_noaa.forecasts_expanded_v2

# COMMAND ----------

# DBTITLE 1,v3 Clustering Keys
# MAGIC %sql -- Show clustering keys for v3 (audit_update_ts IS included)
# MAGIC SHOW CREATE TABLE leigh_robertson_fevm_catalog.silver_noaa.forecasts_expanded_v3

# COMMAND ----------

# DBTITLE 1,Watermark on v2 (Not Clustered)
# MAGIC %sql
# MAGIC -- Watermark query on v2: audit_update_ts is NOT a clustering column
# MAGIC -- This requires examining all files (full table scan)
# MAGIC SELECT max(audit_update_ts) AS max_audit_ts
# MAGIC FROM leigh_robertson_fevm_catalog.silver_noaa.forecasts_expanded_v2

# COMMAND ----------

# DBTITLE 1,EXPLAIN v2 Watermark (Full Scan)
# MAGIC %sql
# MAGIC -- EXPLAIN the v2 watermark query to observe the full scan behavior
# MAGIC -- Since audit_update_ts is not a clustering column, no file pruning occurs
# MAGIC EXPLAIN FORMATTED
# MAGIC SELECT max(audit_update_ts) AS max_audit_ts
# MAGIC FROM leigh_robertson_fevm_catalog.silver_noaa.forecasts_expanded_v2

# COMMAND ----------

# DBTITLE 1,Watermark on v3 (Clustered)
# MAGIC %sql
# MAGIC -- Watermark query on v3: audit_update_ts IS a clustering column
# MAGIC -- Liquid clustering organizes files by audit_update_ts, enabling file pruning
# MAGIC SELECT max(audit_update_ts) AS max_audit_ts
# MAGIC FROM leigh_robertson_fevm_catalog.silver_noaa.forecasts_expanded_v3
# MAGIC WHERE cast(audit_update_ts AS date) >= current_date()

# COMMAND ----------

# DBTITLE 1,EXPLAIN v3 Watermark (Pruned Scan)
# MAGIC %sql
# MAGIC -- EXPLAIN the v3 watermark query to observe file pruning in action
# MAGIC -- With audit_update_ts as a clustering column, the engine can skip irrelevant files
# MAGIC EXPLAIN FORMATTED
# MAGIC SELECT max(audit_update_ts) AS max_audit_ts
# MAGIC FROM leigh_robertson_fevm_catalog.silver_noaa.forecasts_expanded_v3

# COMMAND ----------

# DBTITLE 1,Row Count Comparison
# MAGIC %sql
# MAGIC -- Row counts after the loop: both tables should have num_iterations * source_rows
# MAGIC SELECT 
# MAGIC   (SELECT count(*) FROM leigh_robertson_fevm_catalog.silver_noaa.forecasts_expanded_v2) AS v2_count,
# MAGIC   (SELECT count(*) FROM leigh_robertson_fevm_catalog.silver_noaa.forecasts_expanded_v3) AS v3_count,
# MAGIC   (SELECT count(*) FROM leigh_robertson_fevm_catalog.silver_noaa.forecasts_expanded) AS source_count

# COMMAND ----------

# DBTITLE 1,Why max() Scans All Files
# MAGIC %md
# MAGIC ## Why the Watermark Query Scans All Files
# MAGIC
# MAGIC The `SELECT max(audit_update_ts)` queries above (cells 10 and 12) both scan all files — even on v3 where `audit_update_ts` is a clustering column. This is expected:
# MAGIC
# MAGIC **Liquid clustering prunes files based on WHERE-clause predicates.** A bare `max()` aggregation has no predicate, so there is nothing to prune against. The engine must examine every file to find the global maximum.
# MAGIC
# MAGIC The real benefit of clustering on `audit_update_ts` appears in the **incremental load step** — when you use the watermark in a WHERE clause to pull only new records. That is where v3 can skip files with older timestamps while v2 must scan everything.

# COMMAND ----------

# DBTITLE 1,Incremental Load on v2 (WHERE clause, not clustered)
# MAGIC %sql
# MAGIC -- Incremental load query on v2: audit_update_ts is NOT a clustering column
# MAGIC -- The WHERE clause on audit_update_ts cannot leverage clustering, so all files are scanned
# MAGIC EXPLAIN FORMATTED
# MAGIC SELECT count(*) AS new_rows
# MAGIC FROM leigh_robertson_fevm_catalog.silver_noaa.forecasts_expanded_v2
# MAGIC WHERE audit_update_ts > '2026-09-23T20:56:00.000Z'

# COMMAND ----------

# DBTITLE 1,Incremental Load on v3 (WHERE clause, clustered)
# MAGIC %sql
# MAGIC -- Incremental load query on v3: audit_update_ts IS a clustering column
# MAGIC -- The WHERE clause on audit_update_ts CAN leverage liquid clustering for file pruning
# MAGIC EXPLAIN FORMATTED
# MAGIC SELECT count(*) AS new_rows
# MAGIC FROM leigh_robertson_fevm_catalog.silver_noaa.forecasts_expanded_v3
# MAGIC WHERE audit_update_ts > '2026-09-23T20:56:00.000Z'

# COMMAND ----------

# DBTITLE 1,Query Profile Comparison
# MAGIC %md
# MAGIC ## Query Profile Comparison: WHERE Clause on audit_update_ts
# MAGIC
# MAGIC When the same `WHERE audit_update_ts > '2026-09-23T20:56:00'` query runs against both tables, the query profiles show a clear difference in how clustering affects file pruning:
# MAGIC
# MAGIC | Metric | v2 (not clustered on audit_update_ts) | v3 (clustered on audit_update_ts) |
# MAGIC | --- | --- | --- |
# MAGIC | Scan time | 111ms | 73ms |
# MAGIC | Files read | 10 | 8 |
# MAGIC | Bytes read | 12.43 MB | 11.93 MB |
# MAGIC | Files pruned | 30 | 33 |
# MAGIC | Bytes pruned | 1.49 GB | 1.49 GB |
# MAGIC | Total query time | 996ms | 634ms |
# MAGIC | Rows scanned | 18.0M (of 147.1M) | 20.1M (of 139.1M) |
# MAGIC
# MAGIC **Key takeaway:** v3 pruned **33 files** compared to v2's 30 — because liquid clustering on `audit_update_ts` physically co-locates rows with similar timestamps, concentrating the matching data into fewer files and leaving more files completely skippable. The result: v3's scan completed in **73ms vs 111ms**, and the overall query finished in **634ms vs 996ms** (~1.6x faster).
# MAGIC
# MAGIC Both tables benefit from Delta's per-file min/max statistics (which is why v2 still prunes 30 of its 40 files), but v3's clustering ensures that the timestamp ranges within each file are tighter. Tighter ranges mean fewer files overlap with the WHERE predicate, so the engine reads fewer files.
# MAGIC
# MAGIC > **Why does v2 prune files at all when `audit_update_ts` is not a clustering column?**
# MAGIC >
# MAGIC > Delta Lake maintains per-file min/max statistics for **every** column — not just clustering columns. When you write `WHERE audit_update_ts > ...`, the engine checks each file's min/max `audit_update_ts` stat and skips files whose maximum falls below the predicate. This is called **data skipping** and it works independently of liquid clustering.
# MAGIC >
# MAGIC > In this demo the synthetic data was loaded in large ordered batches where each batch shared a narrow range of `audit_update_ts` values. That insertion pattern caused timestamps to land somewhat sequentially across files, giving many files non-overlapping timestamp ranges — so data skipping can prune them effectively even without clustering.
# MAGIC >
# MAGIC > In a real production workload, data arrives in less predictable order: late-arriving records, backfills, concurrent writers, and compaction all scatter `audit_update_ts` values across files. Without clustering, most files end up with wide, overlapping min/max ranges and data skipping becomes far less effective. Clustering guarantees tight, non-overlapping ranges regardless of how the data was written — that is its real value.
# MAGIC
# MAGIC **Recap — two distinct steps in incremental loading:**
# MAGIC 1. **Watermark query** (`SELECT max(audit_update_ts)`) — always scans all files regardless of clustering, because there is no WHERE predicate to prune against.
# MAGIC 2. **Incremental load query** (`WHERE audit_update_ts > watermark`) — this is where clustering on `audit_update_ts` pays off, enabling file pruning and faster scans.