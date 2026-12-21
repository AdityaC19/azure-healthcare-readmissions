# Databricks notebook source
# Run once after every For each iteration succeeds.
from datetime import date
from functools import reduce
from pyspark.sql import functions as F

dbutils.widgets.text("catalog_name", "databricks_ac")
dbutils.widgets.text("storage_account", "adiadlsstorage1")
dbutils.widgets.text("ingest_date", "")
catalog = dbutils.widgets.get("catalog_name")
account = dbutils.widgets.get("storage_account")
day = date.fromisoformat(dbutils.widgets.get("ingest_date"))
silver = f"abfss://silver@{account}.dfs.core.windows.net"

# COMMAND ----------

# 1. Reconcile each source against the actual Silver table and its exceptions.
tables = spark.sql(f"SELECT table_name, primary_key FROM {catalog}.config.table_config WHERE is_active")
counts, rejects, failures = [], [], []

for name, key in tables.collect():
    bronze = spark.table(f"{catalog}.bronze.{name}").filter(F.col("_ingest_date") == day)
    target = spark.table(f"{catalog}.silver.{name}")
    issues = spark.read.format("delta").load(f"{silver}/_checks/{name}")
    bad = issues.filter("_reason <> 'duplicate_copy'")
    rejects.append(bad)

    inputs, outputs = bronze.count(), target.count()
    rejected, duplicates = bad.count(), issues.filter("_reason = 'duplicate_copy'").count()
    counts.append((day, name, inputs, outputs, rejected, duplicates))
    unique_today = target.filter(F.col("_ingest_date") == day).select(key).distinct().count()
    if not inputs or inputs != outputs + rejected + duplicates or outputs != unique_today:
        failures.append(name)

# COMMAND ----------

# 2. Only this task writes shared reports. Both are snapshots of the latest load.
report = spark.createDataFrame(counts, ["ingest_date", "entity", "bronze_rows", "silver_rows",
                                       "rejected_rows", "duplicate_copies"])
quarantine = reduce(lambda a, b: a.unionByName(b), rejects)
for name, df in [("dq_results", report), ("quarantine", quarantine)]:
    (df.write.format("delta").mode("overwrite").option("path", f"{silver}/{name}")
       .saveAsTable(f"{catalog}.silver.{name}"))
display(report.orderBy("entity"))

# COMMAND ----------

# 3. Every encounter needs a patient for the death exclusion used in Gold.
patients = spark.table(f"{catalog}.silver.patients")
encounters = spark.table(f"{catalog}.silver.encounters")
if not encounters.join(patients, "patient_id", "left_anti").isEmpty():
    failures.append("unmatched encounter patients")
if failures:
    raise ValueError(f"Silver reconciliation failed: {failures}")
