# Databricks notebook source
# MAGIC %md
# MAGIC # 01. Create the project schema and volume
# MAGIC Run this on Serverless before uploading the source CSV.

# COMMAND ----------

# MAGIC %run ./00_Config

# COMMAND ----------

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {NAMESPACE}").collect()
spark.sql(f"CREATE VOLUME IF NOT EXISTS {NAMESPACE}.`{VOLUME}`").collect()
dbutils.fs.mkdirs(f"{ROOT}/raw")

print("Spark version:", spark.version)
print("Upload the CSV to:", RAW_PATH)
display(spark.sql(f"SHOW VOLUMES IN {NAMESPACE}"))
