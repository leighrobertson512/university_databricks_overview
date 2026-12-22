# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# MAGIC %sql
# MAGIC -- CREATE OR REPLACE TABLE leigh_robertson_fevm_catalog.silver_noaa.forecasts_expanded_v2
# MAGIC -- CLUSTER BY (post_code, startTime, forecastDateLocal, forecastDateUTC)
# MAGIC INSERT INTO leigh_robertson_fevm_catalog.silver_noaa.forecasts_expanded_v2
# MAGIC SELECT *
# MAGIC FROM leigh_robertson_fevm_catalog.silver_noaa.forecasts_expanded

# COMMAND ----------

# MAGIC %sql
# MAGIC -- CREATE OR REPLACE TABLE leigh_robertson_fevm_catalog.silver_noaa.forecasts_expanded_v3
# MAGIC -- CLUSTER BY (post_code, startTime, forecastDateLocal, audit_update_ts) AS 
# MAGIC INSERT INTO leigh_robertson_fevm_catalog.silver_noaa.forecasts_expanded_v3
# MAGIC SELECT *
# MAGIC FROM leigh_robertson_fevm_catalog.silver_noaa.forecasts_expanded

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT date("2026-12-12") - date("2026-11-14")

# COMMAND ----------

# MAGIC %sql 
# MAGIC OPTIMIZE leigh_robertson_fevm_catalog.silver_noaa.forecasts_expanded_v2;

# COMMAND ----------

# MAGIC %sql
# MAGIC OPTIMIZE leigh_robertson_fevm_catalog.silver_noaa.forecasts_expanded_v3;

# COMMAND ----------

# MAGIC %sql 
# MAGIC SELECT count(*)
# MAGIC FROM leigh_robertson_fevm_catalog.silver_noaa.forecasts_expanded_v3

# COMMAND ----------

# DBTITLE 1,Synthetic multi-year insert generator
# MAGIC %sql
# MAGIC -- Set the records_to_insert widget to the number of rows you want to generate.
# MAGIC -- This script requires at least 5,000 rows so it can cycle through at least 5,000 real ZIP codes.
# MAGIC CREATE OR REPLACE TEMP VIEW synthetic_forecasts_batch AS
# MAGIC WITH params AS (
# MAGIC   SELECT CASE
# MAGIC            WHEN CAST(:records_to_insert AS BIGINT) >= 5000 THEN CAST(:records_to_insert AS BIGINT)
# MAGIC            ELSE raise_error('records_to_insert must be at least 5000 to guarantee 5000 unique ZIP codes')
# MAGIC          END AS target_rows
# MAGIC ),
# MAGIC zip_pool AS (
# MAGIC   SELECT
# MAGIC     post_code,
# MAGIC     row_number() OVER (ORDER BY post_code) - 1 AS zip_idx
# MAGIC   FROM (
# MAGIC     SELECT DISTINCT post_code
# MAGIC     FROM leigh_robertson_fevm_catalog.bronze_noaa.zip_code
# MAGIC     WHERE post_code IS NOT NULL
# MAGIC       AND regexp_like(post_code, '^[0-9]{5}$')
# MAGIC   )
# MAGIC ),
# MAGIC zip_meta AS (
# MAGIC   SELECT count(*) AS zip_count
# MAGIC   FROM zip_pool
# MAGIC ),
# MAGIC base_patterns AS (
# MAGIC   SELECT
# MAGIC     number,
# MAGIC     name,
# MAGIC     isDaytime,
# MAGIC     temperature,
# MAGIC     temperatureUnit,
# MAGIC     temperatureTrend,
# MAGIC     probabilityOfPrecipitation,
# MAGIC     dewpoint,
# MAGIC     relativeHumidity,
# MAGIC     windSpeed,
# MAGIC     windDirection,
# MAGIC     icon,
# MAGIC     shortForecast,
# MAGIC     detailedForecast,
# MAGIC     timezoneOffset,
# MAGIC     to_timestamp(replace(startTime, 'T', ' ')) AS base_local_start_ts,
# MAGIC     to_timestamp(replace(endTime, 'T', ' ')) AS base_local_end_ts,
# MAGIC     row_number() OVER (ORDER BY post_code, forecastDateUTC, startTime, number) - 1 AS pattern_idx
# MAGIC   FROM leigh_robertson_fevm_catalog.silver_noaa.forecasts_expanded
# MAGIC ),
# MAGIC pattern_meta AS (
# MAGIC   SELECT count(*) AS pattern_count
# MAGIC   FROM base_patterns
# MAGIC ),
# MAGIC seed_rows AS (
# MAGIC   SELECT
# MAGIC     r.id AS synthetic_id,
# MAGIC     pmod(r.id, pm.pattern_count) AS pattern_idx,
# MAGIC     pmod(r.id, zm.zip_count) AS zip_idx,
# MAGIC     date_add(DATE'2023-01-01', CAST(pmod(r.id, 1461) AS INT)) AS local_forecast_date
# MAGIC   FROM params p
# MAGIC   CROSS JOIN range(CAST(:records_to_insert AS BIGINT)) r
# MAGIC   CROSS JOIN pattern_meta pm
# MAGIC   CROSS JOIN zip_meta zm
# MAGIC ),
# MAGIC timed_rows AS (
# MAGIC   SELECT
# MAGIC     s.synthetic_id,
# MAGIC     z.post_code,
# MAGIC     b.number,
# MAGIC     b.name,
# MAGIC     b.isDaytime,
# MAGIC     b.temperature,
# MAGIC     b.temperatureUnit,
# MAGIC     b.temperatureTrend,
# MAGIC     b.probabilityOfPrecipitation,
# MAGIC     b.dewpoint,
# MAGIC     b.relativeHumidity,
# MAGIC     b.windSpeed,
# MAGIC     b.windDirection,
# MAGIC     b.icon,
# MAGIC     b.shortForecast,
# MAGIC     b.detailedForecast,
# MAGIC     b.timezoneOffset,
# MAGIC     s.local_forecast_date,
# MAGIC     to_timestamp(concat(CAST(s.local_forecast_date AS STRING), ' ', date_format(b.base_local_start_ts, 'HH:mm:ss'))) AS synthetic_local_start_ts,
# MAGIC     unix_timestamp(b.base_local_end_ts) - unix_timestamp(b.base_local_start_ts) AS duration_seconds,
# MAGIC     (CASE WHEN substring(b.timezoneOffset, 1, 1) = '-' THEN -1 ELSE 1 END)
# MAGIC       * (CAST(substring(b.timezoneOffset, 2, 2) AS INT) * 60 + CAST(substring(b.timezoneOffset, 5, 2) AS INT)) AS offset_minutes
# MAGIC   FROM seed_rows s
# MAGIC   INNER JOIN base_patterns b
# MAGIC     ON s.pattern_idx = b.pattern_idx
# MAGIC   INNER JOIN zip_pool z
# MAGIC     ON s.zip_idx = z.zip_idx
# MAGIC ),
# MAGIC final_rows AS (
# MAGIC   SELECT
# MAGIC     post_code,
# MAGIC     number,
# MAGIC     name,
# MAGIC     concat(date_format(synthetic_local_start_ts, 'yyyy-MM-dd'), 'T', date_format(synthetic_local_start_ts, 'HH:mm:ss')) AS startTime,
# MAGIC     concat(
# MAGIC       date_format(timestampadd(SECOND, duration_seconds, synthetic_local_start_ts), 'yyyy-MM-dd'),
# MAGIC       'T',
# MAGIC       date_format(timestampadd(SECOND, duration_seconds, synthetic_local_start_ts), 'HH:mm:ss')
# MAGIC     ) AS endTime,
# MAGIC     isDaytime,
# MAGIC     temperature,
# MAGIC     temperatureUnit,
# MAGIC     temperatureTrend,
# MAGIC     probabilityOfPrecipitation,
# MAGIC     dewpoint,
# MAGIC     relativeHumidity,
# MAGIC     windSpeed,
# MAGIC     windDirection,
# MAGIC     icon,
# MAGIC     shortForecast,
# MAGIC     detailedForecast,
# MAGIC     timestampadd(MINUTE, -offset_minutes, synthetic_local_start_ts) AS audit_update_ts,
# MAGIC     timezoneOffset,
# MAGIC     date_format(timestampadd(MINUTE, -offset_minutes, synthetic_local_start_ts), 'yyyy-MM-dd HH:mm:ss') AS startTimeUTC,
# MAGIC     date_format(
# MAGIC       timestampadd(MINUTE, -offset_minutes, timestampadd(SECOND, duration_seconds, synthetic_local_start_ts)),
# MAGIC       'yyyy-MM-dd HH:mm:ss'
# MAGIC     ) AS endTimeUTC,
# MAGIC     CAST(timestampadd(MINUTE, -offset_minutes, synthetic_local_start_ts) AS DATE) AS forecastDateUTC,
# MAGIC     CAST(synthetic_local_start_ts AS DATE) AS forecastDateLocal
# MAGIC   FROM timed_rows
# MAGIC )
# MAGIC SELECT *
# MAGIC FROM final_rows;
# MAGIC
# MAGIC INSERT INTO leigh_robertson_fevm_catalog.silver_noaa.forecasts_expanded_v2
# MAGIC SELECT *
# MAGIC FROM synthetic_forecasts_batch;
# MAGIC
# MAGIC INSERT INTO leigh_robertson_fevm_catalog.silver_noaa.forecasts_expanded_v3
# MAGIC SELECT *
# MAGIC FROM synthetic_forecasts_batch;
# MAGIC
# MAGIC SELECT
# MAGIC   s.post_code,
# MAGIC   s.startTime,
# MAGIC   s.forecastDateLocal,
# MAGIC   s.forecastDateUTC,
# MAGIC   s.audit_update_ts,
# MAGIC   m.inserted_rows,
# MAGIC   m.unique_zip_codes,
# MAGIC   m.min_forecast_date_local,
# MAGIC   m.max_forecast_date_local
# MAGIC FROM (
# MAGIC   SELECT
# MAGIC     post_code,
# MAGIC     startTime,
# MAGIC     forecastDateLocal,
# MAGIC     forecastDateUTC,
# MAGIC     audit_update_ts
# MAGIC   FROM synthetic_forecasts_batch
# MAGIC   ORDER BY forecastDateUTC, post_code, startTime
# MAGIC   LIMIT 5
# MAGIC ) s
# MAGIC CROSS JOIN (
# MAGIC   SELECT
# MAGIC     count(*) AS inserted_rows,
# MAGIC     count(DISTINCT post_code) AS unique_zip_codes,
# MAGIC     min(forecastDateLocal) AS min_forecast_date_local,
# MAGIC     max(forecastDateLocal) AS max_forecast_date_local
# MAGIC   FROM synthetic_forecasts_batch
# MAGIC ) m
# MAGIC ORDER BY s.forecastDateUTC, s.post_code, s.startTime;
# MAGIC

# COMMAND ----------

# MAGIC %sql 
# MAGIC SELECT max(cast(audit_update_ts as date))
# MAGIC FROM leigh_robertson_fevm_catalog.silver_noaa.forecasts_expanded_v2

# COMMAND ----------

# MAGIC %sql 
# MAGIC SELECT max(for) 
# MAGIC FROM serverless_stable_7lg3y6_catalog.bronze_noaa.zip_code

# COMMAND ----------

# MAGIC %sql
# MAGIC OPTIMIZE leigh_robertson_fevm_catalog.silver_noaa.forecasts_expanded_v2

# COMMAND ----------

# MAGIC %sql 
# MAGIC SELECT 