# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
"""
https://www.zippopotam.us/
"""

# COMMAND ----------

# MAGIC %run ./00_variables

# COMMAND ----------

# MAGIC %run ./utils_file

# COMMAND ----------


"""
For a faster process
1. upload the zip_code.csv volume and read then write to the table

"""
from pyspark.sql.functions import col, lpad

volume_path = "/Volumes/leigh_robertson_fevm_catalog/bronze_noaa/raw_data/zip_code.csv"

# Read CSV data from volume
df = spark.read.csv(volume_path, header=True, inferSchema=True)

# Cast post_code to zero-padded string and drop _rescued_data if present
df_clean = df.withColumn("post_code", lpad(col("post_code").cast("string"), 5, "0"))
if "_rescued_data" in df_clean.columns:
    df_clean = df_clean.drop("_rescued_data")

# Append to the zip_code table in bronze_noaa schema
#target_table = "leigh_robertson_fevm_catalog.bronze_noaa.zip_code"
df_clean.write.mode("append").saveAsTable(target_table)

print(f"Appended {df_clean.count()} rows to {target_table}")

# COMMAND ----------

import requests
import pandas as pd
import time
def get_zip_code_data(zip_code):
    try: 
        # Construct the API request URL
        url = f'http://api.zippopotam.us/us/{zip_code}'

        # Make the GET request
        response = requests.get(url)

        # Parse the response
        if response.status_code == 200:
            data = response.json()
        else:
            print(f"Failed to retrieve {zip_code} data.")
            
        df = pd.DataFrame(data)
        return df
    except Exception as e:
        print(f'{zip_code} is not valid')

# COMMAND ----------

import requests
import pandas as pd
import time

def get_zip_code_data(zip_code):
    try:
        # Construct the API request URL
        url = f'http://api.zippopotam.us/us/{zip_code}'

        # Make the GET request
        response = requests.get(url)

        # Check if the request was successful
        if response.status_code != 200:
            raise Exception(f"Failed to retrieve {zip_code} data.")

        # Parse the response
        data = response.json()

        # Check if the data contains places (i.e., the zip code is valid)
        if not data['places']:
            raise Exception(f"No data found for {zip_code}.")  # Raise an exception if no places are found

        # Convert data to DataFrame
        df = pd.DataFrame(data)
        return df

    except Exception as e:
        print(f"{zip_code} is not valid: {e}")
        return None  # Return None to indicate failure



# COMMAND ----------

def replace_spaces_in_column_names(df):
    for col_name in df.columns:
        new_col_name = col_name.replace(' ', '_')
        df = df.withColumnRenamed(col_name, new_col_name)
    return df

# COMMAND ----------

from pyspark.sql.functions import col, lit, current_timestamp
def load_and_clean_zip_code_data(df):
  
  df_spark = spark.createDataFrame(df)
  df_spark = (df_spark.withColumn("latitude", col("places.latitude"))
              .withColumn("longitude", col("places.longitude"))
              .withColumn('place_name', col("places.place name"))
              .withColumn("state", col("places.state"))
              .withColumn("state_abbreviation", col("places.state abbreviation"))
              .withColumn("audit_update_ts", lit(current_timestamp()))
              .drop("places")        
              )
  df_spark = replace_spaces_in_column_names(df_spark).withColumn("post_code", col("post_code").cast("STRING")) #cast as string to ensure leading zeros are respected
  table_name = zip_code_table_name
  match_columns, update_columns, insert_columns = generate_match_insert_columns("post_code", df_spark)
  merge_sql = dynamic_merge_sql(table_name, "updates", match_columns, update_columns, insert_columns)
  df_spark.createOrReplaceTempView("updates")
  spark.sql(merge_sql)
  zip_code = df_spark.select("post_code").first()[0]
  print(f'Loaded {zip_code}')


# COMMAND ----------

def load_zip_codes(start, end):
    for zip_code in range(int(start), int(end) + 1):
        zip_code = (f'{zip_code:05}')  # Format zip code to be 5 digits
        print(f'loading zip code: {zip_code}')
        df = get_zip_code_data(zip_code)
        if df is not None:
            load_and_clean_zip_code_data(df)
            #sleep to limit API calls
        time.sleep(5)

# Call the function with variables from 00_variables
load_zip_codes(start_zip, end_zip)


# COMMAND ----------

# DBTITLE 1,Overwrite zip_code table from volume
from pyspark.sql.functions import col, lpad

# Read CSV data from volume
df = spark.read.csv("/Volumes/serverless_stable_7lg3y6_catalog/bronze_noaa/sample_table", header=True, inferSchema=True)

# Cast post_code to zero-padded string and drop _rescued_data
df_clean = (
    df.withColumn("post_code", lpad(col("post_code").cast("string"), 5, "0"))
      .drop("_rescued_data")
)

# Overwrite the bronze zip_code table using INSERT OVERWRITE (preserves table metadata)
df_clean.createOrReplaceTempView("volume_zip_data")
spark.sql(f"INSERT OVERWRITE {zip_code_table_name} SELECT * FROM volume_zip_data")

print(f"Overwrote {zip_code_table_name} with {df_clean.count()} rows")