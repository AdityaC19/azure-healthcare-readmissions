CREATE TABLE databricks_ac.silver.dq_results (
  ingest_date DATE,
  entity STRING COLLATE UTF8_BINARY,
  bronze_rows BIGINT,
  silver_rows BIGINT,
  rejected_rows BIGINT,
  duplicate_copies BIGINT)
USING delta
LOCATION 'abfss://silver@adiadlsstorage1.dfs.core.windows.net/dq_results'
TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'false',
  'delta.minReaderVersion' = '1',
  'delta.minWriterVersion' = '2',
  'hdp.snapshot' = 'readmissions_v1');
