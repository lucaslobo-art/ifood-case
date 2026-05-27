# Databricks notebook source
# MAGIC %md
# MAGIC ## Import libs

# COMMAND ----------

import requests

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configs

# COMMAND ----------

target_dir = "/Volumes/workspace/default/landing_zone/"
months = ['01', '02', '03', '04', '05']
yellow_base = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2023-{}.parquet"
green_base  = "https://d37ci6vzurychx.cloudfront.net/trip-data/green_tripdata_2023-{}.parquet"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Load and save files

# COMMAND ----------

for month in months:
    # Yellow
    yellow_url = yellow_base.format(month)
    yellow_path = f"{target_dir}yellow_tripdata_2023-{month}.parquet"
    r = requests.get(yellow_url)
    with open(yellow_path, "wb") as f:
        f.write(r.content)
    print(f"Downloaded: {yellow_path}")

    # Green
    green_url = green_base.format(month)
    green_path = f"{target_dir}green_tripdata_2023-{month}.parquet"
    r = requests.get(green_url)
    with open(green_path, "wb") as f:
        f.write(r.content)
    print(f"Downloaded: {green_path}")