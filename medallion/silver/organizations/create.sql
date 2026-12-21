CREATE TABLE databricks_ac.silver.organizations (
  organization_id STRING COLLATE UTF8_BINARY,
  name STRING COLLATE UTF8_BINARY,
  city STRING COLLATE UTF8_BINARY,
  state STRING COLLATE UTF8_BINARY,
  _ingest_date DATE,
  _source_file STRING COLLATE UTF8_BINARY)
USING delta
LOCATION 'abfss://silver@adiadlsstorage1.dfs.core.windows.net/organizations'
TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'false',
  'delta.minReaderVersion' = '1',
  'delta.minWriterVersion' = '2',
  'hdp.snapshot' = 'readmissions_v1');
