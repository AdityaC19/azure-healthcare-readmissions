CREATE TABLE databricks_ac.silver.patients (
  patient_id STRING COLLATE UTF8_BINARY,
  birth_date DATE,
  death_date DATE,
  gender STRING COLLATE UTF8_BINARY,
  race STRING COLLATE UTF8_BINARY,
  ethnicity STRING COLLATE UTF8_BINARY,
  county STRING COLLATE UTF8_BINARY,
  state STRING COLLATE UTF8_BINARY,
  zip3 STRING COLLATE UTF8_BINARY,
  _ingest_date DATE,
  _source_file STRING COLLATE UTF8_BINARY)
USING delta
LOCATION 'abfss://silver@adiadlsstorage1.dfs.core.windows.net/patients'
TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'false',
  'delta.minReaderVersion' = '1',
  'delta.minWriterVersion' = '2',
  'hdp.snapshot' = 'readmissions_v1');
