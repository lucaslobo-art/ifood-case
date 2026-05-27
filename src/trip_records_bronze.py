# Databricks notebook source
# MAGIC %md
# MAGIC ## Import libs

# COMMAND ----------

from pyspark.sql import SparkSession
from pyspark.sql.functions import col

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configs

# COMMAND ----------

DATA_PRODUCT = "trip_records"
months = ['01', '02', '03', '04', '05']
yellow_paths = [f"/Volumes/workspace/default/landing_zone/yellow_tripdata_2023-{month}.parquet" for month in months]
green_paths  = [f"/Volumes/workspace/default/landing_zone/green_tripdata_2023-{month}.parquet" for month in months]

# COMMAND ----------

# MAGIC %md
# MAGIC ## Extract files

# COMMAND ----------

# Yellow
dfs_yellow = []
for path in yellow_paths:
    df_y = spark.read.parquet(path)
    dfs_yellow.append(df_y)
    print(f"Yellow file: {path} | Rows: {df_y.count()} | Columns: {df_y.columns}")

# Green
dfs_green = []
for path in green_paths:
    df_g = spark.read.parquet(path)
    dfs_green.append(df_g)
    print(f"Green file: {path} | Rows: {df_g.count()} | Columns: {df_g.columns}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Union each files

# COMMAND ----------

# Yellow
df_yellow_bronze = dfs_yellow[0]
for df_y in dfs_yellow[1:]:
    df_yellow_bronze = df_yellow_bronze.unionByName(df_y, allowMissingColumns=True)

# Green
df_green_bronze = dfs_green[0]
for df_g in dfs_green[1:]:
    df_green_bronze = df_green_bronze.unionByName(df_g, allowMissingColumns=True)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create schema, validate and write bronze tables

# COMMAND ----------

spark.sql("CREATE SCHEMA IF NOT EXISTS trip_records")

# Yellow
if df_yellow_bronze.count() > 0:
    df_yellow_bronze.write.mode("overwrite").saveAsTable("trip_records.yellow_bronze")
    print("Yellow bronze table created!")
else:
    print("Yellow bronze DataFrame is empty. Table not created.")

# Green
if df_green_bronze.count() > 0:
    df_green_bronze.write.mode("overwrite").saveAsTable("trip_records.green_bronze")
    print("Green bronze table created!")
else:
    print("Green bronze DataFrame is empty. Table not created.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check tables

# COMMAND ----------

display(spark.table("trip_records.yellow_bronze"))

# COMMAND ----------

display(spark.table("trip_records.green_bronze"))