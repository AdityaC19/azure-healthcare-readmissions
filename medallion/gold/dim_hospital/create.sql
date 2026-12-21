CREATE TABLE databricks_ac.gold.dim_hospital (
  hospital_id STRING COLLATE UTF8_BINARY,
  hospital_name STRING COLLATE UTF8_BINARY,
  city STRING COLLATE UTF8_BINARY,
  state STRING COLLATE UTF8_BINARY)
USING delta
LOCATION 'abfss://gold@adiadlsstorage1.dfs.core.windows.net/dim_hospital'
TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'false',
  'delta.minReaderVersion' = '1',
  'delta.minWriterVersion' = '2',
  'hdp.snapshot' = 'readmissions_v1');
