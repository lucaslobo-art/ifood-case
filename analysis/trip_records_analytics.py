# Databricks notebook source
# MAGIC %md
# MAGIC ## Import libs

# COMMAND ----------

from pyspark.sql.functions import avg, hour, col, month, year, round, sum, concat, lpad, lit

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read source

# COMMAND ----------

df_gold = spark.table("trip_records.taxis_gold")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Pergunta 1: Qual a média mensal de valor total dos yellow táxis?

# COMMAND ----------

df_yellow_monthly_avg = (
    df_gold
    .filter(col("taxi_color") == "yellow")
    .groupBy(year(col("tpep_pickup_datetime")).alias("year"), month(col("tpep_pickup_datetime")).alias("month"))
    .agg(avg(col("total_amount")).alias("total_amount_avg"))
    .orderBy("year", "month")
)

display(df_yellow_monthly_avg)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Pergunta 2: Qual a média de passageiros por cada hora do dia que pegaram táxi (toda a frota) em Maio?

# COMMAND ----------

df_may = df_gold.filter(
    (month(col("tpep_pickup_datetime")) == 5) &
    (year(col("tpep_pickup_datetime")) == 2023)
)

df_passenger_avg_per_hour = (
    df_may
    .groupBy(hour(col("tpep_pickup_datetime")).alias("pickup_hour"))
    .agg(round(avg(col("passenger_count")), 2).alias("avg_passenger_count"))
    .orderBy("pickup_hour")
)

display(df_passenger_avg_per_hour)