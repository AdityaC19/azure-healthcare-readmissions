-- Databricks notebook source
-- Run once after 00. Reruns insert missing defaults and preserve existing settings.
-- To disable a default row, set is_active to false.
CREATE TABLE IF NOT EXISTS databricks_ac.config.table_config (
    table_name STRING,
    source_folder STRING,
    source_format STRING,
    primary_key STRING,
    load_type STRING,
    is_active BOOLEAN
) USING DELTA;

-- COMMAND ----------

-- One row per source folder. Use the Silver name for primary_key.
MERGE INTO databricks_ac.config.table_config AS t
USING (SELECT * FROM VALUES
    ('patients', 'patients', 'parquet', 'patient_id', 'MERGE', true),
    ('organizations', 'organizations', 'parquet', 'organization_id', 'MERGE', true),
    ('payers', 'payers', 'parquet', 'payer_id', 'MERGE', true),
    ('encounters', 'encounters', 'parquet', 'encounter_id', 'MERGE', true),
    ('conditions', 'conditions', 'parquet', 'condition_key', 'MERGE', true),
    ('claims', 'claims', 'parquet', 'claim_id', 'MERGE', true)
  AS defaults (table_name, source_folder, source_format, primary_key, load_type, is_active)) AS s
ON t.table_name = s.table_name
WHEN NOT MATCHED THEN INSERT *;

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS databricks_ac.config.column_config (
    table_name STRING,
    ordinal INT,
    source_column STRING,
    target_column STRING,
    target_datatype STRING,
    transformation STRING,
    is_active BOOLEAN
) USING DELTA;

-- COMMAND ----------

-- Only mapped fields reach Silver. SHA256_STRUCT uses mapped column names in the listed order.
MERGE INTO databricks_ac.config.column_config AS t
USING (SELECT * FROM VALUES
    ('patients', 1, 'Id', 'patient_id', 'string', 'TRIM', true),
    ('patients', 2, 'BIRTHDATE', 'birth_date', 'date', 'CAST', true),
    ('patients', 3, 'DEATHDATE', 'death_date', 'date', 'CAST', true),
    ('patients', 4, 'GENDER', 'gender', 'string', 'TRIM', true),
    ('patients', 5, 'RACE', 'race', 'string', 'TRIM', true),
    ('patients', 6, 'ETHNICITY', 'ethnicity', 'string', 'TRIM', true),
    ('patients', 7, 'COUNTY', 'county', 'string', 'TRIM', true),
    ('patients', 8, 'STATE', 'state', 'string', 'TRIM', true),
    ('patients', 9, 'ZIP', 'zip3', 'string', 'ZIP3', true),
    ('organizations', 1, 'Id', 'organization_id', 'string', 'TRIM', true),
    ('organizations', 2, 'NAME', 'name', 'string', 'TRIM', true),
    ('organizations', 3, 'CITY', 'city', 'string', 'TRIM', true),
    ('organizations', 4, 'STATE', 'state', 'string', 'TRIM', true),
    ('payers', 1, 'Id', 'payer_id', 'string', 'TRIM', true),
    ('payers', 2, 'NAME', 'name', 'string', 'TRIM', true),
    ('payers', 3, 'OWNERSHIP', 'ownership', 'string', 'TRIM', true),
    ('payers', 4, 'STATE_HEADQUARTERED', 'state_headquartered', 'string', 'TRIM', true),
    ('encounters', 1, 'Id', 'encounter_id', 'string', 'TRIM', true),
    ('encounters', 2, 'PATIENT', 'patient_id', 'string', 'TRIM', true),
    ('encounters', 3, 'ORGANIZATION', 'organization_id', 'string', 'TRIM', true),
    ('encounters', 4, 'PROVIDER', 'provider_id', 'string', 'TRIM', true),
    ('encounters', 5, 'PAYER', 'payer_id', 'string', 'TRIM', true),
    ('encounters', 6, 'ENCOUNTERCLASS', 'encounter_class', 'string', 'LOWER', true),
    ('encounters', 7, 'START', 'start_ts', 'timestamp', 'CAST', true),
    ('encounters', 8, 'STOP', 'stop_ts', 'timestamp', 'CAST', true),
    ('encounters', 9, 'CODE', 'snomed_code', 'string', 'TRIM', true),
    ('encounters', 10, 'DESCRIPTION', 'description', 'string', 'TRIM', true),
    ('encounters', 11, 'BASE_ENCOUNTER_COST', 'base_encounter_cost', 'decimal(18,2)', 'CAST', true),
    ('encounters', 12, 'TOTAL_CLAIM_COST', 'total_claim_cost', 'decimal(18,2)', 'CAST', true),
    ('encounters', 13, 'PAYER_COVERAGE', 'payer_coverage', 'decimal(18,2)', 'CAST', true),
    ('encounters', 14, 'REASONCODE', 'reason_code', 'string', 'TRIM', true),
    ('encounters', 15, 'REASONDESCRIPTION', 'reason_description', 'string', 'TRIM', true),
    ('conditions', 1, 'PATIENT', 'patient_id', 'string', 'TRIM', true),
    ('conditions', 2, 'ENCOUNTER', 'encounter_id', 'string', 'TRIM', true),
    ('conditions', 3, 'START', 'onset_date', 'date', 'CAST', true),
    ('conditions', 4, 'STOP', 'abatement_date', 'date', 'CAST', true),
    ('conditions', 5, 'SYSTEM', 'code_system', 'string', 'TRIM', true),
    ('conditions', 6, 'CODE', 'snomed_code', 'string', 'TRIM', true),
    ('conditions', 7, 'DESCRIPTION', 'description', 'string', 'TRIM', true),
    ('claims', 1, 'Id', 'claim_id', 'string', 'TRIM', true),
    ('claims', 2, 'PATIENTID', 'patient_id', 'string', 'TRIM', true),
    ('claims', 3, 'PROVIDERID', 'provider_id', 'string', 'TRIM', true),
    ('claims', 4, 'PRIMARYPATIENTINSURANCEID', 'primary_insurance_id', 'string', 'TRIM', true),
    ('claims', 5, 'SECONDARYPATIENTINSURANCEID', 'secondary_insurance_id', 'string', 'TRIM', true),
    ('claims', 6, 'DEPARTMENTID', 'department_id', 'string', 'TRIM', true),
    ('claims', 7, 'PATIENTDEPARTMENTID', 'patient_department_id', 'string', 'TRIM', true),
    ('claims', 8, 'DIAGNOSIS1', 'diagnosis_1', 'string', 'TRIM', true),
    ('claims', 9, 'DIAGNOSIS2', 'diagnosis_2', 'string', 'TRIM', true),
    ('claims', 10, 'DIAGNOSIS3', 'diagnosis_3', 'string', 'TRIM', true),
    ('claims', 11, 'DIAGNOSIS4', 'diagnosis_4', 'string', 'TRIM', true),
    ('claims', 12, 'DIAGNOSIS5', 'diagnosis_5', 'string', 'TRIM', true),
    ('claims', 13, 'DIAGNOSIS6', 'diagnosis_6', 'string', 'TRIM', true),
    ('claims', 14, 'DIAGNOSIS7', 'diagnosis_7', 'string', 'TRIM', true),
    ('claims', 15, 'DIAGNOSIS8', 'diagnosis_8', 'string', 'TRIM', true),
    ('claims', 16, 'REFERRINGPROVIDERID', 'referring_provider_id', 'string', 'TRIM', true),
    ('claims', 17, 'APPOINTMENTID', 'appointment_id', 'string', 'TRIM', true),
    ('claims', 18, 'CURRENTILLNESSDATE', 'current_illness_ts', 'timestamp', 'CAST', true),
    ('claims', 19, 'SERVICEDATE', 'service_ts', 'timestamp', 'CAST', true),
    ('claims', 20, 'SUPERVISINGPROVIDERID', 'supervising_provider_id', 'string', 'TRIM', true),
    ('claims', 21, 'STATUS1', 'status_1', 'string', 'TRIM', true),
    ('claims', 22, 'STATUS2', 'status_2', 'string', 'TRIM', true),
    ('claims', 23, 'STATUSP', 'status_patient', 'string', 'TRIM', true),
    ('claims', 24, 'OUTSTANDING1', 'outstanding_1', 'decimal(18,2)', 'CAST', true),
    ('claims', 25, 'OUTSTANDING2', 'outstanding_2', 'decimal(18,2)', 'CAST', true),
    ('claims', 26, 'OUTSTANDINGP', 'outstanding_patient', 'decimal(18,2)', 'CAST', true),
    ('claims', 27, 'LASTBILLEDDATE1', 'last_billed_1_ts', 'timestamp', 'CAST', true),
    ('claims', 28, 'LASTBILLEDDATE2', 'last_billed_2_ts', 'timestamp', 'CAST', true),
    ('claims', 29, 'LASTBILLEDDATEP', 'last_billed_patient_ts', 'timestamp', 'CAST', true),
    ('claims', 30, 'HEALTHCARECLAIMTYPEID1', 'claim_type_1', 'string', 'TRIM', true),
    ('claims', 31, 'HEALTHCARECLAIMTYPEID2', 'claim_type_2', 'string', 'TRIM', true),
    ('conditions', 8, 'patient_id,encounter_id,snomed_code', 'condition_key', 'string', 'SHA256_STRUCT', true)
  AS defaults (table_name, ordinal, source_column, target_column, target_datatype, transformation, is_active)) AS s
ON t.table_name = s.table_name AND t.target_column = s.target_column
WHEN NOT MATCHED THEN INSERT *;

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS databricks_ac.config.dq_config (
    table_name STRING,
    rule_name STRING,
    rule_expression STRING,
    severity STRING,
    is_active BOOLEAN
) USING DELTA;

-- COMMAND ----------

-- ERROR rejects a row. WARN reports it and keeps the row. Restrict edits to trusted maintainers.
MERGE INTO databricks_ac.config.dq_config AS t
USING (SELECT * FROM VALUES
    ('patients', 'missing_patient_id', 'patient_id IS NOT NULL', 'ERROR', true),
    ('patients', 'invalid_birth_range', 'birth_date <= current_date()', 'ERROR', true),
    ('patients', 'death_before_birth', 'death_date IS NULL OR death_date >= birth_date', 'ERROR', true),
    ('organizations', 'missing_organization_id', 'organization_id IS NOT NULL', 'ERROR', true),
    ('payers', 'missing_payer_id', 'payer_id IS NOT NULL', 'ERROR', true),
    ('encounters', 'missing_encounter_id', 'encounter_id IS NOT NULL', 'ERROR', true),
    ('encounters', 'missing_patient_id', 'patient_id IS NOT NULL', 'ERROR', true),
    ('encounters', 'missing_start', 'start_ts IS NOT NULL', 'ERROR', true),
    ('encounters', 'stop_before_start', 'stop_ts IS NULL OR stop_ts >= start_ts', 'ERROR', true),
    ('encounters', 'negative_cost', 'total_claim_cost IS NULL OR total_claim_cost >= 0', 'ERROR', true),
    ('conditions', 'missing_patient_id', 'patient_id IS NOT NULL', 'ERROR', true),
    ('conditions', 'missing_code', 'snomed_code IS NOT NULL', 'ERROR', true),
    ('claims', 'missing_claim_id', 'claim_id IS NOT NULL', 'ERROR', true),
    ('claims', 'missing_patient_id', 'patient_id IS NOT NULL', 'ERROR', true)
  AS defaults (table_name, rule_name, rule_expression, severity, is_active)) AS s
ON t.table_name = s.table_name AND t.rule_name = s.rule_name
WHEN NOT MATCHED THEN INSERT *;
