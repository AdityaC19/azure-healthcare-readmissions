CREATE TABLE databricks_ac.silver.conditions (
  patient_id STRING COLLATE UTF8_BINARY,
  encounter_id STRING COLLATE UTF8_BINARY,
  onset_date DATE,
  abatement_date DATE,
  code_system STRING COLLATE UTF8_BINARY,
  snomed_code STRING COLLATE UTF8_BINARY,
  description STRING COLLATE UTF8_BINARY,
  _ingest_date DATE,
  _source_file STRING COLLATE UTF8_BINARY,
  condition_key STRING COLLATE UTF8_BINARY)
USING delta
LOCATION 'abfss://silver@adiadlsstorage1.dfs.core.windows.net/conditions'
TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'false',
  'delta.minReaderVersion' = '1',
  'delta.minWriterVersion' = '2',
  'hdp.snapshot' = 'readmissions_v1');
