CREATE TABLE databricks_ac.gold.fact_inpatient_stay (
  encounter_id STRING COLLATE UTF8_BINARY,
  patient_key STRING COLLATE UTF8_BINARY,
  hospital_id STRING COLLATE UTF8_BINARY,
  payer_id STRING COLLATE UTF8_BINARY,
  admit_date DATE,
  discharge_date DATE,
  discharge_month DATE,
  length_of_stay_days INT,
  condition_family STRING COLLATE UTF8_BINARY,
  total_claim_cost DECIMAL(18,2),
  payer_coverage DECIMAL(18,2),
  is_index_stay BOOLEAN,
  readmit_30d BOOLEAN,
  days_to_readmit INT)
USING delta
LOCATION 'abfss://gold@adiadlsstorage1.dfs.core.windows.net/fact_inpatient_stay'
TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'false',
  'delta.minReaderVersion' = '1',
  'delta.minWriterVersion' = '2',
  'hdp.snapshot' = 'readmissions_v1');
