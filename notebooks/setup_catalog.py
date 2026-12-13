# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
spark.sql("CREATE CATALOG IF NOT EXISTS bronze")
spark.sql("CREATE SCHEMA IF NOT EXISTS bronze.sample_mflix")
spark.sql("CREATE VOLUME IF NOT EXISTS bronze.sample_mflix.staging")

# COMMAND ----------

display(spark.sql("SHOW VOLUMES IN bronze.sample_mflix"))