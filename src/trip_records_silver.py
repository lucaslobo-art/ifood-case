# Databricks notebook source
# MAGIC %md
# MAGIC ## Import libs

# COMMAND ----------

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, year, month

# COMMAND ----------

# MAGIC %md
# MAGIC # Yellow

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read source

# COMMAND ----------

spark = SparkSession.builder.getOrCreate()
df_yellow_bronze = spark.table("trip_records.yellow_bronze")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Organize types and add new columns

# COMMAND ----------

# Desc columns according dictionary
vendor_map = {
    "1": "Creative Mobile Technologies, LLC",
    "2": "Curb Mobility, LLC",
    "6": "Myle Technologies Inc",
    "7": "Helix"
}
ratecode_map = {
    "1": "Standard rate",
    "2": "JFK",
    "3": "Newark",
    "4": "Nassau or Westchester",
    "5": "Negotiated fare",
    "6": "Group ride",
    "99": "Null/unknown"
}
payment_type_map = {
    "0": "Flex Fare trip",
    "1": "Credit card",
    "2": "Cash",
    "3": "No charge",
    "4": "Dispute",
    "5": "Unknown",
    "6": "Voided trip"
}

df_yellow_silver = (
    df_yellow_bronze
    .withColumnRenamed("Airport_fee", "airport_fee")
    .withColumn("vendorid", col("vendorid").cast("int").cast("string"))
    .withColumn("vendor_desc", 
        when(col("vendorid") == "1", vendor_map["1"])
       .when(col("vendorid") == "2", vendor_map["2"])
       .when(col("vendorid") == "6", vendor_map["6"])
       .when(col("vendorid") == "7", vendor_map["7"])
       .otherwise("Unknown"))
    .withColumn("ratecodeid", col("ratecodeid").cast("int").cast("string"))
    .withColumn("ratecode_desc", 
        when(col("ratecodeid") == "1", ratecode_map["1"])
       .when(col("ratecodeid") == "2", ratecode_map["2"])
       .when(col("ratecodeid") == "3", ratecode_map["3"])
       .when(col("ratecodeid") == "4", ratecode_map["4"])
       .when(col("ratecodeid") == "5", ratecode_map["5"])
       .when(col("ratecodeid") == "6", ratecode_map["6"])
       .when(col("ratecodeid") == "99", ratecode_map["99"])
       .otherwise("Unknown"))
    .withColumn("payment_type", col("payment_type").cast("int").cast("string"))
    .withColumn("payment_type_desc", 
        when(col("payment_type") == "0", payment_type_map["0"])
       .when(col("payment_type") == "1", payment_type_map["1"])
       .when(col("payment_type") == "2", payment_type_map["2"])
       .when(col("payment_type") == "3", payment_type_map["3"])
       .when(col("payment_type") == "4", payment_type_map["4"])
       .when(col("payment_type") == "5", payment_type_map["5"])
       .when(col("payment_type") == "6", payment_type_map["6"])
       .otherwise("Unknown"))
    .withColumn("tpep_pickup_datetime", col("tpep_pickup_datetime").cast("timestamp"))
    .withColumn("tpep_dropoff_datetime", col("tpep_dropoff_datetime").cast("timestamp"))
    .withColumn("passenger_count", col("passenger_count").cast("integer"))
    .withColumn("trip_distance", col("trip_distance").cast("double"))
    .withColumn("pulocationid", col("pulocationid").cast("string"))
    .withColumn("dolocationid", col("dolocationid").cast("string"))
    .withColumn("fare_amount", col("fare_amount").cast("double"))
    .withColumn("extra", col("extra").cast("double"))
    .withColumn("mta_tax", col("mta_tax").cast("double"))
    .withColumn("tip_amount", col("tip_amount").cast("double"))
    .withColumn("tolls_amount", col("tolls_amount").cast("double"))
    .withColumn("improvement_surcharge", col("improvement_surcharge").cast("double"))
    .withColumn("total_amount", col("total_amount").cast("double"))
    .withColumn("congestion_surcharge", col("congestion_surcharge").cast("double"))
    .withColumn("airport_fee", col("airport_fee").cast("double"))
)

# Removing records outside the selected year and months for both pickup and dropoff
df_yellow_silver = df_yellow_silver.filter(
    (year(col("tpep_pickup_datetime")) == 2023) & (month(col("tpep_pickup_datetime")).isin([1, 2, 3, 4, 5])) &
    (year(col("tpep_dropoff_datetime")) == 2023) & (month(col("tpep_dropoff_datetime")).isin([1, 2, 3, 4, 5]))
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validate and write table

# COMMAND ----------

if df_yellow_silver.count() > 0:
    df_yellow_silver.write.mode("overwrite").saveAsTable("trip_records.yellow_silver")
    print("Tabela silver (yellow) criada com sucesso!")
else:
    print("DataFrame yellow_silver está vazio. Tabela não criada.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check table

# COMMAND ----------

display(spark.table("trip_records.yellow_silver"))

# COMMAND ----------

# MAGIC %md
# MAGIC # Green

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read source

# COMMAND ----------

spark = SparkSession.builder.getOrCreate()
df_green_bronze = spark.table("trip_records.green_bronze")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Organize types and add new columns

# COMMAND ----------

# Desc columns according dictionary
vendor_map = {
    "1": "Creative Mobile Technologies, LLC",
    "2": "Curb Mobility, LLC",
    "6": "Myle Technologies Inc"
}
ratecode_map = {
    "1": "Standard rate",
    "2": "JFK",
    "3": "Newark",
    "4": "Nassau or Westchester",
    "5": "Negotiated fare",
    "6": "Group ride",
    "99": "Null/unknown"
}
payment_type_map = {
    "0": "Flex Fare trip",
    "1": "Credit card",
    "2": "Cash",
    "3": "No charge",
    "4": "Dispute",
    "5": "Unknown",
    "6": "Voided trip"
}
trip_type_map = {
    "1": "Street-hail",
    "2": "Dispatch"
}

df_green_silver = (
    df_green_bronze
    .withColumn("vendorid", col("vendorid").cast("int").cast("string"))
    .withColumn("vendor_desc", 
        when(col("vendorid") == "1", vendor_map["1"])
       .when(col("vendorid") == "2", vendor_map["2"])
       .when(col("vendorid") == "6", vendor_map["6"])
       .otherwise("Unknown"))
    .withColumn("ratecodeid", col("ratecodeid").cast("int").cast("string"))
    .withColumn("ratecode_desc", 
        when(col("ratecodeid") == "1", ratecode_map["1"])
       .when(col("ratecodeid") == "2", ratecode_map["2"])
       .when(col("ratecodeid") == "3", ratecode_map["3"])
       .when(col("ratecodeid") == "4", ratecode_map["4"])
       .when(col("ratecodeid") == "5", ratecode_map["5"])
       .when(col("ratecodeid") == "6", ratecode_map["6"])
       .when(col("ratecodeid") == "99", ratecode_map["99"])
       .otherwise("Unknown"))
    .withColumn("payment_type", col("payment_type").cast("int").cast("string"))
    .withColumn("payment_type_desc", 
        when(col("payment_type") == "0", payment_type_map["0"])
       .when(col("payment_type") == "1", payment_type_map["1"])
       .when(col("payment_type") == "2", payment_type_map["2"])
       .when(col("payment_type") == "3", payment_type_map["3"])
       .when(col("payment_type") == "4", payment_type_map["4"])
       .when(col("payment_type") == "5", payment_type_map["5"])
       .when(col("payment_type") == "6", payment_type_map["6"])
       .otherwise("Unknown"))
    .withColumn("trip_type", col("trip_type").cast("int").cast("string"))
    .withColumn("trip_type_desc", 
        when(col("trip_type") == "1", trip_type_map["1"])
       .when(col("trip_type") == "2", trip_type_map["2"])
       .otherwise("Unknown"))
    .withColumn("lpep_pickup_datetime", col("lpep_pickup_datetime").cast("timestamp"))
    .withColumn("lpep_dropoff_datetime", col("lpep_dropoff_datetime").cast("timestamp"))
    .withColumn("passenger_count", col("passenger_count").cast("integer"))
    .withColumn("trip_distance", col("trip_distance").cast("double"))
    .withColumn("pulocationid", col("pulocationid").cast("string"))
    .withColumn("dolocationid", col("dolocationid").cast("string"))
    .withColumn("fare_amount", col("fare_amount").cast("double"))
    .withColumn("extra", col("extra").cast("double"))
    .withColumn("mta_tax", col("mta_tax").cast("double"))
    .withColumn("tip_amount", col("tip_amount").cast("double"))
    .withColumn("tolls_amount", col("tolls_amount").cast("double"))
    .withColumn("ehail_fee", col("ehail_fee").cast("double"))
    .withColumn("improvement_surcharge", col("improvement_surcharge").cast("double"))
    .withColumn("total_amount", col("total_amount").cast("double"))
    .withColumn("congestion_surcharge", col("congestion_surcharge").cast("double"))
)

# Removing records outside the selected year and months for both pickup and dropoff
df_green_silver = df_green_silver.filter(
    (year(col("lpep_pickup_datetime")) == 2023) & (month(col("lpep_pickup_datetime")).isin([1, 2, 3, 4, 5])) &
    (year(col("lpep_dropoff_datetime")) == 2023) & (month(col("lpep_dropoff_datetime")).isin([1, 2, 3, 4, 5]))
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validate and write table

# COMMAND ----------

if df_green_silver.count() > 0:
    df_green_silver.write.mode("overwrite").saveAsTable("trip_records.green_silver")
    print("Tabela silver (green) criada com sucesso!")
else:
    print("DataFrame green_silver está vazio. Tabela não criada.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check table

# COMMAND ----------

display(spark.table("trip_records.green_silver"))