# Databricks notebook source
# Pass {{tasks.read_metadata.values.table_list}} to the For each task.
dbutils.widgets.text("catalog_name", "databricks_ac")
catalog = dbutils.widgets.get("catalog_name")

tables = spark.sql(f"""
    SELECT DISTINCT table_name FROM {catalog}.config.table_config
    WHERE is_active ORDER BY table_name
""")
table_list = [row.table_name for row in tables.collect()]

if not table_list:
    raise ValueError("No active tables found")

print(table_list)
dbutils.jobs.taskValues.set(key="table_list", value=table_list)
