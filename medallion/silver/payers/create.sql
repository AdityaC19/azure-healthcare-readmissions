CREATE TABLE databricks_ac.silver.payers (
  payer_id STRING COLLATE UTF8_BINARY,
  name STRING COLLATE UTF8_BINARY,
  ownership STRING COLLATE UTF8_BINARY,
  state_headquartered STRING COLLATE UTF8_BINARY,
  _ingest_date DATE,
  _source_file STRING COLLATE UTF8_BINARY)
USING delta
LOCATION 'abfss://silver@adiadlsstorage1.dfs.core.windows.net/payers'
TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'false',
  'delta.minReaderVersion' = '1',
  'delta.minWriterVersion' = '2',
  'hdp.snapshot' = 'readmissions_v1');
