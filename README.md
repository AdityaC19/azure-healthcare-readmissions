# 30-day hospital readmissions on Azure

**Azure Data Factory · ADLS Gen2 · Azure Databricks · PySpark · Delta Lake · Unity Catalog**

How often does a patient return for inpatient care within 30 days of discharge? This project uses synthetic Synthea records to measure readmissions by hospital, payer, condition family and discharge month.

The unit of analysis is **one completed inpatient stay**. A single stay can have several claims, so the pipeline keeps claims separate and takes costs directly from encounters. This prevents duplicate stays and inflated cost totals.

## Architecture

```mermaid
flowchart TD
    A["ADLS Gen2 · Landing<br/>Synthea CSV and JSON"] -->|Azure Data Factory| B["Bronze · Dated Parquet files"]
    B -->|Databricks| C["Bronze · Six Delta tables"]
    C -->|PySpark validation| D["Silver · Typed and deduplicated records"]
    C -->|Quality checks| Q["Silver · Quality results and quarantine"]
    D --> E["Gold · Patient, hospital and payer dimensions"]
    D --> F["Gold · Inpatient stays"]
    E -->|Hospital and payer| G["Gold · Monthly readmissions"]
    F -->|Eligible stays| G
```

## From landing to Silver

**Ingestion.** Azure Data Factory converts the landing files to Parquet and writes each dataset to a dated folder such as `bronze/encounters/2026-12-01/`. Databricks selects a single date shared by all six datasets. If several dates qualify, the run requires an explicit `ingest_date`.

**Bronze.** Databricks preserves the source columns as strings and adds the ingestion date from the folder, the source file path and a record hash. Unity Catalog registers the external Delta tables under a separate `bronze/_delta/` path. Reruns refresh the snapshot and leave the Parquet files untouched.

**Silver.** PySpark trims strings, converts blanks to nulls and validates dates, timestamps and decimal amounts. Identifiers stay as strings to preserve leading zeroes.

| Dataset | Silver transformation |
| --- | --- |
| Patients | Validate birth and death dates, remove direct identifiers and retain the first three ZIP digits. |
| Encounters | Normalize encounter class, validate the stay timeline and cast costs and coverage to decimals. |
| Conditions | Derive a key from patient, encounter and condition code. Preserve onset and end dates. |
| Organizations | Keep the organization ID, name, city and state for the hospital dimension. |
| Payers | Standardize payer ID, name, ownership and headquarters state. |
| Claims | Preserve diagnosis codes, parse service and billing timestamps and type outstanding balances. |

### Data quality and reconciliation

Identical valid records collapse to one row per business key. When valid records with the same key disagree, the source has no reliable update timestamp to identify a winner. The pipeline quarantines the conflicting group for review.

`silver.quarantine` records the reason, source path and record hash so rejected rows can be traced back to Bronze. `silver.dq_results` reconciles each dataset using the following rule.

**Bronze rows = Silver rows + rejected rows + duplicate copies removed**

Gold checks that Silver tables share one snapshot and have unique keys. A completed inpatient stay with no matching patient stops the run because the death exclusion cannot be evaluated reliably.

## Databricks Gold model

| Delta table | One row per | Key fields and measures |
| --- | --- | --- |
| `gold.dim_patient` | Patient | SHA-256 patient key, age band, demographics and distinct condition family count |
| `gold.dim_hospital` | Organization | Hospital ID, name, city and state |
| `gold.dim_payer` | Payer | Payer ID and name |
| `gold.fact_inpatient_stay` | Completed inpatient encounter | Admission and discharge dates, length of stay, encounter cost, coverage and readmission flags |
| `gold.agg_readmission_monthly` | Discharge month, hospital name, payer name and condition family | Eligible stays, readmissions, readmission rate, total cost and average length of stay |

### How the 30-day rate works

1. Keep completed inpatient encounters and order each patient's stays by admission time, discharge time and encounter ID.
2. Use `LEAD` to find the next inpatient admission for that patient. Calculate the gap from the current discharge in UTC calendar days.
3. Exclude stays with a recorded death on or before discharge from the eligible population. These stays remain in the fact table.
4. Flag an eligible stay when the next admission falls **0 through 30 days** after discharge. A gap of 31 days or no subsequent admission produces a false flag.

For example, a patient discharged on January 2 and readmitted on February 1 has a 30-day gap. The readmission counts toward **January**, the month of the original discharge.

When combining hospitals or months, divide the summed counts to give each eligible stay equal weight.

```sql
SELECT
    discharge_month,
    SUM(index_stays) AS eligible_stays,
    SUM(readmissions_30d) AS readmissions,
    ROUND(100.0 * SUM(readmissions_30d) / NULLIF(SUM(index_stays), 0), 1) AS readmission_pct
FROM gold.agg_readmission_monthly
GROUP BY discharge_month
ORDER BY discharge_month;
```

The optional claims model keeps outstanding balances in `gold.fact_claims` and `gold.agg_claims_monthly`. It runs independently of the readmission calculation.

> **Scope** — This repository documents the pipeline through the Databricks Gold layer. It uses synthetic data and a simplified readmission definition. The calculation does not require a full 30-day follow-up period, so stays near the end of the snapshot may have incomplete follow-up.
