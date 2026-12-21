# Databricks notebook source
dbutils.widgets.text("catalog_name", "databricks_ac")
dbutils.widgets.dropdown("include_claims", "false", ["false", "true"])
catalog = dbutils.widgets.get("catalog_name")
include_claims = dbutils.widgets.get("include_claims") == "true"

# 1. Compare Silver entities with their Gold dimensions and facts.
def check(label, expected, actual):
    print(f"{label}: expected {expected}, found {actual}")
    if expected != actual:
        raise ValueError(f"Gold reconciliation failed for {label}")

def count(table):
    return spark.table(f"{catalog}.{table}").count()

check("Patients", count("silver.patients"), count("gold.dim_patient"))
check("Hospitals", count("silver.organizations"), count("gold.dim_hospital"))
check("Payers", count("silver.payers"), count("gold.dim_payer"))
stays = spark.table(f"{catalog}.silver.encounters").filter("encounter_class = 'inpatient' AND stop_ts IS NOT NULL")
check("Completed stays", stays.count(), count("gold.fact_inpatient_stay"))

# COMMAND ----------

# 2. Match monthly totals to the fact. Compute the overall rate from counts.
fact = spark.sql(f"""
    SELECT count(*) AS eligible, count_if(readmit_30d) AS readmitted
    FROM {catalog}.gold.fact_inpatient_stay WHERE is_index_stay
""").first()
monthly = spark.sql(f"""
    SELECT coalesce(sum(index_stays), 0) AS eligible, coalesce(sum(readmissions_30d), 0) AS readmitted
    FROM {catalog}.gold.agg_readmission_monthly
""").first()
check("Eligible stays", fact.eligible, monthly.eligible)
check("30-day readmissions", fact.readmitted, monthly.readmitted)
if fact.eligible:
    print(f"Readmission rate: {fact.readmitted / fact.eligible:.1%}")

if include_claims:
    check("Claims", count("silver.claims"), count("gold.fact_claims"))
    total = spark.sql(f"SELECT sum(claim_count) FROM {catalog}.gold.agg_claims_monthly").first()[0]
    check("Monthly claim total", count("gold.fact_claims"), total)
