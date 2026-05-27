# Databricks notebook source
# MAGIC %md
# MAGIC ## Import libs

# COMMAND ----------

from pyspark.sql.functions import col, lit

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read sources and organize columns

# COMMAND ----------

# Yellow
df_yellow = spark.table("trip_records.yellow_silver").select(
    col("vendorid"),
    col("passenger_count"),
    col("total_amount"),
    col("tpep_pickup_datetime"),
    col("tpep_dropoff_datetime")
).withColumn("taxi_color", lit("yellow"))

# Green
df_green = spark.table("trip_records.green_silver").select(
    col("vendorid"),
    col("passenger_count"),
    col("total_amount"),
    col("lpep_pickup_datetime").alias("tpep_pickup_datetime"),
    col("lpep_dropoff_datetime").alias("tpep_dropoff_datetime")
).withColumn("taxi_color", lit("green"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Union datasets

# COMMAND ----------

df_gold = df_yellow.unionByName(df_green)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validate and write table

# COMMAND ----------

if df_gold.count() > 0:
    df_gold.write.mode("overwrite").saveAsTable("trip_records.taxis_gold")
    print("Tabela gold criada com sucesso!")
else:
    print("DataFrame gold está vazio. Tabela não criada.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check table

# COMMAND ----------

display(spark.table("trip_records.taxis_gold"))