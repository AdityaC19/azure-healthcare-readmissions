CREATE TABLE databricks_ac.silver.encounters (
  encounter_id STRING COLLATE UTF8_BINARY,
  patient_id STRING COLLATE UTF8_BINARY,
  organization_id STRING COLLATE UTF8_BINARY,
  provider_id STRING COLLATE UTF8_BINARY,
  payer_id STRING COLLATE UTF8_BINARY,
  encounter_class STRING COLLATE UTF8_BINARY,
  start_ts TIMESTAMP,
  stop_ts TIMESTAMP,
  snomed_code STRING COLLATE UTF8_BINARY,
  description STRING COLLATE UTF8_BINARY,
  base_encounter_cost DECIMAL(18,2),
  total_claim_cost DECIMAL(18,2),
  payer_coverage DECIMAL(18,2),
  reason_code STRING COLLATE UTF8_BINARY,
  reason_description STRING COLLATE UTF8_BINARY,
  _ingest_date DATE,
  _source_file STRING COLLATE UTF8_BINARY)
USING delta
LOCATION 'abfss://silver@adiadlsstorage1.dfs.core.windows.net/encounters'
TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'false',
  'delta.minReaderVersion' = '1',
  'delta.minWriterVersion' = '2',
  'hdp.snapshot' = 'readmissions_v1');
