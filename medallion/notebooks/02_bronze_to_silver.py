# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# For each passes table_name = {{input}}. ADF supplies the same ingest_date to every worker.
from datetime import date
from pyspark.sql import functions as F, Window

dbutils.widgets.text("catalog_name", "databricks_ac")
dbutils.widgets.text("storage_account", "adiadlsstorage1")
dbutils.widgets.text("ingest_date", "")
dbutils.widgets.text("table_name", "")

catalog = dbutils.widgets.get("catalog_name")
account = dbutils.widgets.get("storage_account")
day = date.fromisoformat(dbutils.widgets.get("ingest_date"))
name = dbutils.widgets.get("table_name")

# COMMAND ----------

# 1. Read the configuration for this table only.
def config(table):
    return spark.table(f"{catalog}.config.{table}").filter(
        (F.col("table_name") == name) & F.col("is_active")
    )

settings = config("table_config").first()
columns = config("column_config").orderBy("ordinal").collect()
rules = config("dq_config").collect()
if not settings or not columns or settings.load_type != "MERGE":
    raise ValueError(f"Check the active MERGE configuration for {name}")
key = settings.primary_key

# COMMAND ----------

# 2. Preserve all input rows in Bronze Delta, separate from the Parquet folder.
bronze = f"abfss://bronze@{account}.dfs.core.windows.net"
silver = f"abfss://silver@{account}.dfs.core.windows.net"
# folder = f"{bronze}/{settings.source_folder}/"
# paths = [p.path for p in dbutils.fs.ls(folder) if p.name.rstrip("/") in (str(day), f"ingest_date={day}")]
# if len(paths) != 1:
#     raise ValueError(f"Expected one folder for {name} on {day}")

# raw = spark.read.format(settings.source_format).load(paths[0])

path = f"{bronze}/{settings.source_folder}/{day}/{name}.parquet"

print(f"Reading: {path}")

raw = spark.read.format(settings.source_format).load(path)

if raw.isEmpty():
    raise ValueError(f"Empty input for {name}")

bronze_df = raw.select(
    "*", F.lit(day).alias("_ingest_date"), F.col("_metadata.file_path").alias("_source_file"),
    F.sha2(F.to_json(F.struct(*raw.columns)), 256).alias("_record_hash")
)
(bronze_df.write.format("delta").mode("overwrite").option("path", f"{bronze}/_delta/{name}")
    .saveAsTable(f"{catalog}.bronze.{name}"))

# COMMAND ----------

# 3. Select only approved fields. A bad nonblank cast is a rejection, not a missing value.
mapped, errors, derived = [], [], []
for c in columns:
    if c.transformation == "SHA256_STRUCT":
        derived.append(c)
        continue

    value = F.trim(F.col(c.source_column))
    value = F.when(F.length(value) > 0, value)
    if c.transformation == "LOWER":
        value = F.lower(value)
    elif c.transformation == "UPPER":
        value = F.upper(value)
    elif c.transformation == "ZIP3":
        value = F.substring(value, 1, 3)
    elif c.transformation not in ("TRIM", "CAST"):
        raise ValueError(f"Unknown transformation {c.transformation}")
    mapped.append(value.alias(c.target_column))

df = spark.table(f"{catalog}.bronze.{name}").select(*mapped, "_ingest_date", "_source_file", "_record_hash")
casts = {}
for c in columns:
    if c.transformation != "SHA256_STRUCT" and c.target_datatype.lower() != "string":
        col = c.target_column
        casts[col] = F.expr(f"try_cast(`{col}` AS {c.target_datatype})")
        errors.append(F.when(F.col(col).isNotNull() & casts[col].isNull(), F.lit(f"invalid_{col}")))

df = df.withColumn(
    "_parse",
    F.concat_ws("|", *errors) if errors else F.lit("")
)

if casts:
    df = df.withColumns(casts)
for c in derived:
    parts = [part.strip() for part in c.source_column.split(",")]
    payload = F.to_json(F.struct(*parts), {"ignoreNullFields": "false"})
    df = df.withColumn(c.target_column, F.sha2(payload, 256))

# COMMAND ----------

# 4. Reject bad rows and conflicting versions. Keep one copy of identical payloads.
# Start with parse errors and null primary-key checks as base rejection reasons
reasons = [F.when(F.col("_parse") != "", F.col("_parse")), F.when(F.col(key).isNull(), "null_key")]
# Evaluate each DQ rule: WARN rules only log counts; others become rejection reasons
for rule in rules:
    failed = ~F.coalesce(F.expr(rule.rule_expression), F.lit(False))
    if rule.severity == "WARN":
        print(rule.rule_name, df.filter(failed).count())
    else:
        reasons.append(F.when(failed, rule.rule_name))

# Combine all rejection reasons into a pipe-delimited column; blank means the row passed
df = df.withColumn("_reason", F.concat_ws("|", *reasons)).drop("_parse")
# Keep only rows with no rejection reasons
valid = df.filter("_reason = ''")
# Build a struct of all business columns (excluding internal _ cols) for dedup comparison
payload = F.struct(*[c for c in valid.columns if not c.startswith("_")])
# Window over the primary key to detect duplicates and conflicts
group = Window.partitionBy(key)
# SHA-256 digest of the payload to compare row content across duplicates
digest = F.sha2(F.to_json(payload), 256)
# Flag rows where the same key has different payloads (conflicting versions)
conflict = F.min(digest).over(group) != F.max(digest).over(group)
# Deterministic ranking to keep exactly one copy per key
rank = F.row_number().over(group.orderBy("_source_file", "_record_hash"))

# Tag conflicting keys and extra duplicate copies with a reason
ranked = valid.withColumn("_reason", F.when(conflict, "conflicting_key").when(rank > 1, "duplicate_copy"))
# Final clean rows: no conflicts, no duplicates, drop internal tracking columns
good = ranked.filter("_reason IS NULL").drop("_reason", "_record_hash")
# Combine DQ-rejected rows with conflict/duplicate rows into a single issues set
issues = df.filter("_reason != ''").unionByName(ranked.filter("_reason IS NOT NULL"))

# Each worker writes only its own exceptions. Notebook 03 combines them.
# Persist issue rows with entity name, source info, and rejection reason to a Delta checks table
(issues.select(F.lit(name).alias("entity"), "_ingest_date", "_source_file", "_record_hash", "_reason")
    .write.format("delta").mode("overwrite").save(f"{silver}/_checks/{name}"))

# COMMAND ----------

# 5. Create an empty target on first use, then run the same upsert on every load.
if good.isEmpty():
    raise ValueError(f"No valid rows for {name}. Review {silver}/_checks/{name}")

target = f"{catalog}.silver.{name}"
if not spark.catalog.tableExists(target):
    good.limit(0).write.format("delta").option("path", f"{silver}/{name}").saveAsTable(target)

good.createOrReplaceTempView("incoming")
spark.sql(f"""
    MERGE INTO {target} AS t
    USING incoming AS s ON t.`{key}` = s.`{key}`
    WHEN MATCHED THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
""")
