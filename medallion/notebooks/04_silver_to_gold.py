# Databricks notebook source
from datetime import date
from pyspark.sql import functions as F, Window

dbutils.widgets.text("catalog_name", "databricks_ac")
dbutils.widgets.text("storage_account", "adiadlsstorage1")
dbutils.widgets.text("ingest_date", "")
dbutils.widgets.dropdown("include_claims", "false", ["false", "true"])

catalog = dbutils.widgets.get("catalog_name")
account = dbutils.widgets.get("storage_account")
snapshot = date.fromisoformat(dbutils.widgets.get("ingest_date"))
include_claims = dbutils.widgets.get("include_claims") == "true"
spark.conf.set("spark.sql.session.timeZone", "UTC")

def silver(name):
    return spark.table(f"{catalog}.silver.{name}")

def gold(name):
    return spark.table(f"{catalog}.gold.{name}")

# COMMAND ----------

# Keys are supplied at each call. Null-safe equality handles missing payer names and dates.
def merge_gold(df, name, keys):
    target = f"{catalog}.gold.{name}"
    path = f"abfss://gold@{account}.dfs.core.windows.net/{name}"
    if not spark.catalog.tableExists(target):
        (df.limit(0).write.format("delta").option("path", path)
           .option("delta.enableDeletionVectors", "false").saveAsTable(target))

    condition = " AND ".join(f"t.{k} <=> s.{k}" for k in keys)
    df.createOrReplaceTempView("incoming")
    spark.sql(f"""
        MERGE INTO {target} AS t
        USING incoming AS s ON {condition}
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)

# COMMAND ----------

# 1. Build the three dimensions. Patients are identified in Gold by a SHA-256 key.
patients = silver("patients")

def condition_family(description):
    text = F.lower(description)
    return (F.when(text.rlike("heart failure"), "Heart failure")
            .when(text.rlike("chronic obstructive|copd|emphysema|chronic bronchitis"), "COPD")
            .when(text.rlike("pneumonia"), "Pneumonia")
            .when(text.rlike("diabetes"), "Diabetes")
            .when(text.rlike("myocardial infarction|coronary"), "Coronary disease")
            .when(text.rlike("chronic kidney"), "Chronic kidney disease")
            .otherwise("Other"))

def patient_key():
    return F.sha2("patient_id", 256).alias("patient_key")

dim_hospital = silver("organizations").select(
    F.col("organization_id").alias("hospital_id"), F.col("name").alias("hospital_name"), "city", "state")
dim_payer = silver("payers").select("payer_id", F.col("name").alias("payer_name"))

families = (silver("conditions")
    .withColumn("family", condition_family(F.col("description")))
    .filter("family <> 'Other'")
    .groupBy("patient_id").agg(F.countDistinct("family").alias("chronic_condition_count")))

age_at = F.least(F.col("death_date"), F.lit(snapshot))
age = F.floor(F.months_between(age_at, F.col("birth_date")) / 12)
dim_patient = (patients.join(families, "patient_id", "left")
    .withColumn("age_band", F.when(age < 0, "Unknown").when(age < 18, "0-17")
                .when(age < 45, "18-44").when(age < 65, "45-64").when(age < 80, "65-79").otherwise("80+"))
    .select(patient_key(), "gender", "race", "ethnicity", "state", "age_band",
            F.coalesce("chronic_condition_count", F.lit(0)).alias("chronic_condition_count")))
merge_gold(dim_hospital, "dim_hospital", ["hospital_id"])
merge_gold(dim_payer, "dim_payer", ["payer_id"])
merge_gold(dim_patient, "dim_patient", ["patient_key"])

# COMMAND ----------

# 2. Find the next completed inpatient stay for each patient. Days 0 and 30 both count.
completed = silver("encounters").filter("encounter_class = 'inpatient' AND stop_ts IS NOT NULL")
timeline = Window.partitionBy("patient_id").orderBy("start_ts", "stop_ts", "encounter_id")
stays = (completed.join(patients.select("patient_id", "death_date"), "patient_id", "inner")
    .withColumn("next_admit_ts", F.lead("start_ts").over(timeline))
    .withColumn("days_to_readmit", F.datediff("next_admit_ts", "stop_ts"))
    .withColumn("is_index_stay", F.col("death_date").isNull() | (F.col("death_date") > F.to_date("stop_ts")))
    .withColumn("readmit_30d", F.col("is_index_stay") &
                F.coalesce(F.col("days_to_readmit").between(0, 30), F.lit(False)))
    .withColumn("condition_family", condition_family(F.coalesce("reason_description", "description")))
    .select("encounter_id", patient_key(), F.col("organization_id").alias("hospital_id"), "payer_id",
            F.to_date("start_ts").alias("admit_date"), F.to_date("stop_ts").alias("discharge_date"),
            F.trunc(F.to_date("stop_ts"), "month").alias("discharge_month"),
            F.datediff("stop_ts", "start_ts").alias("length_of_stay_days"),
            "condition_family", "total_claim_cost", "payer_coverage",
            "is_index_stay", "readmit_30d", "days_to_readmit"))
merge_gold(stays, "fact_inpatient_stay", ["encounter_id"])

# COMMAND ----------

# 3. Attribute readmissions to the discharge month of the original stay.
monthly_keys = ["discharge_month", "hospital_name", "payer_name", "condition_family"]
fact = gold("fact_inpatient_stay")
monthly = (fact.filter("is_index_stay")
    .join(gold("dim_hospital"), "hospital_id", "left")
    .join(gold("dim_payer"), "payer_id", "left")
    .groupBy(*monthly_keys)
    .agg(F.count("*").alias("index_stays"),
         F.sum(F.col("readmit_30d").cast("long")).alias("readmissions_30d"),
         F.sum("total_claim_cost").alias("total_cost"),
         F.avg("length_of_stay_days").alias("avg_length_of_stay_days"))
    .withColumn("readmission_rate", F.round(F.col("readmissions_30d") / F.col("index_stays"), 4)))
merge_gold(monthly, "agg_readmission_monthly", monthly_keys)

# COMMAND ----------

# 4. Optional claims balances stay separate from the inpatient fact.
if include_claims:
    claims = silver("claims").select(
        F.sha2("claim_id", 256).alias("claim_key"), patient_key(),
        F.to_date("service_ts").alias("service_date"), F.trunc(F.to_date("service_ts"), "month").alias("service_month"),
        "status_1", "status_2", "status_patient", "outstanding_1", "outstanding_2", "outstanding_patient")
    merge_gold(claims, "fact_claims", ["claim_key"])
    by_month = (gold("fact_claims").groupBy("service_month")
        .agg(F.count("*").alias("claim_count"), F.countDistinct("patient_key").alias("patient_count"),
             F.sum("outstanding_1").alias("outstanding_1"),
             F.sum("outstanding_2").alias("outstanding_2"),
             F.sum("outstanding_patient").alias("outstanding_patient")))
    merge_gold(by_month, "agg_claims_monthly", ["service_month"])
