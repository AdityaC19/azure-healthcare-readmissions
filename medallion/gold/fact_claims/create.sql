CREATE TABLE databricks_ac.gold.fact_claims (
  claim_key STRING COLLATE UTF8_BINARY,
  patient_key STRING COLLATE UTF8_BINARY,
  service_date DATE,
  service_month DATE,
  status_1 STRING COLLATE UTF8_BINARY,
  status_2 STRING COLLATE UTF8_BINARY,
  status_patient STRING COLLATE UTF8_BINARY,
  outstanding_1 DECIMAL(18,2),
  outstanding_2 DECIMAL(18,2),
  outstanding_patient DECIMAL(18,2))
USING delta
LOCATION 'abfss://gold@adiadlsstorage1.dfs.core.windows.net/fact_claims'
TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'false',
  'delta.minReaderVersion' = '1',
  'delta.minWriterVersion' = '2',
  'hdp.snapshot' = 'readmissions_v1');
