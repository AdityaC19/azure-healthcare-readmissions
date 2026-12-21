# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# Run once, then run setup_metadata.sql. The catalog and ADLS locations already exist.
dbutils.widgets.text("catalog_name", "databricks_ac")
catalog = dbutils.widgets.get("catalog_name")

for schema in ["bronze", "silver", "gold", "config"]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")

# COMMAND ----------


