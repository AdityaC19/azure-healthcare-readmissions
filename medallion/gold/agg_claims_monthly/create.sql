CREATE TABLE databricks_ac.gold.agg_claims_monthly (
  service_month DATE,
  claim_count BIGINT,
  patient_count BIGINT,
  outstanding_1 DECIMAL(28,2),
  outstanding_2 DECIMAL(28,2),
  outstanding_patient DECIMAL(28,2))
USING delta
LOCATION 'abfss://gold@adiadlsstorage1.dfs.core.windows.net/agg_claims_monthly'
TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'false',
  'delta.minReaderVersion' = '1',
  'delta.minWriterVersion' = '2',
  'hdp.snapshot' = 'readmissions_v1');
