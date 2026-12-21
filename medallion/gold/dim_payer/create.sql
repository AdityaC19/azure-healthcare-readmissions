CREATE TABLE databricks_ac.gold.dim_payer (
  payer_id STRING COLLATE UTF8_BINARY,
  payer_name STRING COLLATE UTF8_BINARY)
USING delta
LOCATION 'abfss://gold@adiadlsstorage1.dfs.core.windows.net/dim_payer'
TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'false',
  'delta.minReaderVersion' = '1',
  'delta.minWriterVersion' = '2',
  'hdp.snapshot' = 'readmissions_v1');
