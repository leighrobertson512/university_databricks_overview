# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# dependencies = [
#   "noaa_sdk",
# ]
# ///
# Variant of 03_weather_ingest that lands the raw NOAA forecast response as JSON files in a
# managed UC volume, partitioned by UTC load date, instead of MERGEing into the bronze table.
#
# Output layout:
#   /Volumes/<catalog>/<bronze_schema>/<volume>/forecasts/2026-10-26/<post_code>_<HHMMSS>.json

# COMMAND ----------

# MAGIC %pip install noaa_sdk

# COMMAND ----------

# MAGIC %run ./00_variables

# COMMAND ----------

from noaa_sdk import NOAA
from datetime import datetime, timezone
import json
import os
import time

# COMMAND ----------

dbutils.widgets.text('state', default_state)
dbutils.widgets.text('volume_name', 'raw_data')

# COMMAND ----------

volume_name = dbutils.widgets.get('volume_name')
spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.{bronze_schema}.{volume_name}")

volume_root = f"/Volumes/{catalog}/{bronze_schema}/{volume_name}/forecasts"

# COMMAND ----------

def get_and_write_forecasts(postal_code, country_code):
    n = NOAA()
    forecasts = n.get_forecasts(postal_code, country_code)

    # Partition folder is the UTC date of the load, e.g. 2026-10-26
    load_ts = datetime.now(timezone.utc)
    partition_dir = f"{volume_root}/{load_ts.strftime('%Y-%m-%d')}"
    os.makedirs(partition_dir, exist_ok=True)

    payload = {
        'post_code': postal_code,
        'country_code': country_code,
        'audit_update_ts': load_ts.isoformat(),
        'forecasts': forecasts,
    }

    file_path = f"{partition_dir}/{postal_code}_{load_ts.strftime('%H%M%S')}.json"
    with open(file_path, 'w') as f:
        json.dump(payload, f, default=str)
    print(f'wrote {len(forecasts)} forecast periods for {postal_code} to {file_path}')

# COMMAND ----------

state = dbutils.widgets.get('state')
state_forecasts = f"""
SELECT distinct post_code
FROM {zip_code_table_name}
WHERE state_abbreviation = '{state}'
"""
df = spark.sql(state_forecasts)
for row in df.collect():
    postal_code = row['post_code']
    try:
        get_and_write_forecasts(postal_code, default_country_code)
        time.sleep(2)
    except Exception as e:
        print(f'Failed to load forecasts for {postal_code}: {e}')
        time.sleep(4)

# COMMAND ----------

# DBTITLE 1,Preview today's partition
today_dir = f"{volume_root}/{datetime.now(timezone.utc).strftime('%Y-%m-%d')}"
display(dbutils.fs.ls(today_dir))

# COMMAND ----------

# DBTITLE 1,Read the landed JSON back (one row per forecast period)
# from pyspark.sql.functions import explode, col
# raw_df = spark.read.option('multiLine', 'true').json(today_dir)
# periods_df = raw_df.select('post_code', 'audit_update_ts', explode('forecasts').alias('f')).select('post_code', 'audit_update_ts', 'f.*')
# display(periods_df)