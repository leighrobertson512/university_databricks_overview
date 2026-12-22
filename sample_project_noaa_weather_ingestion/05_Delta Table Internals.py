# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# DBTITLE 1,Delta Table Internals
# MAGIC %md
# MAGIC # Delta Table Internals
# MAGIC
# MAGIC A Delta table is not a single file — it is a **collection of Parquet data files** managed by a **transaction log** (`_delta_log`). Every write operation (INSERT, UPDATE, DELETE, MERGE) creates new Parquet files and a new transaction log entry. This notebook demonstrates that behavior step by step using the `forecasts_expanded_v3` table.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Bronze layer: ZIP code reference table with geographic coordinates
# MAGIC -- Primary key: post_code
# MAGIC SELECT * FROM leigh_robertson_fevm_catalog.bronze_noaa.zip_code LIMIT 10

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Bronze layer: Raw NOAA forecast data per zip code
# MAGIC -- Each row is a forecast period for a given post_code and startTime
# MAGIC SELECT * FROM leigh_robertson_fevm_catalog.bronze_noaa.forecasts LIMIT 10

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Silver layer: Expanded forecasts with derived UTC and local date columns
# MAGIC -- This is a streaming table (SCD Type 1) that serves as the source for our incremental loads
# MAGIC SELECT * FROM leigh_robertson_fevm_catalog.silver_noaa.forecasts_expanded LIMIT 10

# COMMAND ----------

# DBTITLE 1,Examine Table Metadata
# MAGIC %sql
# MAGIC DESCRIBE DETAIL leigh_robertson_fevm_catalog.silver_noaa.forecasts_expanded_v3

# COMMAND ----------

# DBTITLE 1,List Individual Data Files
files = spark.read.table("leigh_robertson_fevm_catalog.silver_noaa.forecasts_expanded_v3").inputFiles()
print(f"Total data files: {len(files)}\n")
for f in files:
    print(f)

# COMMAND ----------

# DBTITLE 1,Impact of a Single INSERT
# MAGIC %md
# MAGIC ## Inserting a Single Record
# MAGIC
# MAGIC Each INSERT creates a **new Parquet file** — even for a single row. The transaction log records this as a new version. Below we check the row count before and after, then list the files to confirm a new one appeared.

# COMMAND ----------

# DBTITLE 1,Row Count Before Insert
# MAGIC %sql
# MAGIC SELECT COUNT(*) AS row_count_before_insert FROM leigh_robertson_fevm_catalog.silver_noaa.forecasts_expanded_v3

# COMMAND ----------

# DBTITLE 1,Insert a Single Record
# MAGIC %sql
# MAGIC INSERT INTO leigh_robertson_fevm_catalog.silver_noaa.forecasts_expanded_v3
# MAGIC SELECT * FROM leigh_robertson_fevm_catalog.silver_noaa.forecasts_expanded LIMIT 1

# COMMAND ----------

# DBTITLE 1,Row Count After Insert
# MAGIC %sql
# MAGIC SELECT COUNT(*) AS row_count_after_insert FROM leigh_robertson_fevm_catalog.silver_noaa.forecasts_expanded_v3

# COMMAND ----------

# DBTITLE 1,List Files After Insert
files = spark.read.table("leigh_robertson_fevm_catalog.silver_noaa.forecasts_expanded_v3").inputFiles()
print(f"Total data files after INSERT: {len(files)}\n")
for f in files:
    print(f)

# COMMAND ----------

# DBTITLE 1,File Compaction with OPTIMIZE
# MAGIC %md
# MAGIC ## OPTIMIZE: File Compaction
# MAGIC
# MAGIC Small files hurt read performance. The `OPTIMIZE` command compacts many small Parquet files into fewer, larger ones. After running it, the file count should drop while the row count stays the same.

# COMMAND ----------

# DBTITLE 1,Run OPTIMIZE
# MAGIC %sql
# MAGIC OPTIMIZE leigh_robertson_fevm_catalog.silver_noaa.forecasts_expanded_v3

# COMMAND ----------

# DBTITLE 1,List Files After Optimize
files = spark.read.table("leigh_robertson_fevm_catalog.silver_noaa.forecasts_expanded_v3").inputFiles()
print(f"Total data files after OPTIMIZE: {len(files)}\n")
for f in files:
    print(f)

# COMMAND ----------

# DBTITLE 1,Final Table Metrics
# MAGIC %sql
# MAGIC DESCRIBE DETAIL leigh_robertson_fevm_catalog.silver_noaa.forecasts_expanded_v3

# COMMAND ----------

# DBTITLE 1,Compute Storage Statistics
# MAGIC %sql
# MAGIC
# MAGIC ANALYZE TABLE leigh_robertson_fevm_catalog.silver_noaa.forecasts_expanded_v3 COMPUTE STORAGE METRICS;

# COMMAND ----------

# DBTITLE 1,Vacuum with Zero Retention
# Lower the table's retention duration to 0 so VACUUM RETAIN 0 HOURS passes the safety check
spark.sql("""
    ALTER TABLE leigh_robertson_fevm_catalog.silver_noaa.forecasts_expanded_v3
    SET TBLPROPERTIES ('delta.deletedFileRetentionDuration' = 'interval 0 hours')
""")

spark.sql("VACUUM leigh_robertson_fevm_catalog.silver_noaa.forecasts_expanded_v3 RETAIN 0 HOURS")

# Reset retention duration to the default (7 days)
spark.sql("""
    ALTER TABLE leigh_robertson_fevm_catalog.silver_noaa.forecasts_expanded_v3
    SET TBLPROPERTIES ('delta.deletedFileRetentionDuration' = 'interval 168 hours')
""")

print("VACUUM complete — old data files removed.")

# COMMAND ----------

# MAGIC %sql
# MAGIC ANALYZE TABLE leigh_robertson_fevm_catalog.silver_noaa.forecasts_expanded_v3 COMPUTE STORAGE METRICS;

# COMMAND ----------

