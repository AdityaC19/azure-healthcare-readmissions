CREATE TABLE databricks_ac.bronze.conditions (
  START STRING COLLATE UTF8_BINARY,
  STOP STRING COLLATE UTF8_BINARY,
  PATIENT STRING COLLATE UTF8_BINARY,
  ENCOUNTER STRING COLLATE UTF8_BINARY,
  SYSTEM STRING COLLATE UTF8_BINARY,
  CODE STRING COLLATE UTF8_BINARY,
  DESCRIPTION STRING COLLATE UTF8_BINARY,
  _ingest_date DATE,
  _source_file STRING COLLATE UTF8_BINARY,
  _record_hash STRING COLLATE UTF8_BINARY)
USING delta
LOCATION 'abfss://bronze@adiadlsstorage1.dfs.core.windows.net/_delta/conditions'
TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'false',
  'delta.minReaderVersion' = '1',
  'delta.minWriterVersion' = '2',
  'hdp.snapshot' = 'readmissions_v1');
