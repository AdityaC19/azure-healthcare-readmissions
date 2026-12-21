CREATE TABLE databricks_ac.gold.dim_patient (
  patient_key STRING COLLATE UTF8_BINARY,
  gender STRING COLLATE UTF8_BINARY,
  race STRING COLLATE UTF8_BINARY,
  ethnicity STRING COLLATE UTF8_BINARY,
  state STRING COLLATE UTF8_BINARY,
  age_band STRING COLLATE UTF8_BINARY,
  chronic_condition_count BIGINT)
USING delta
LOCATION 'abfss://gold@adiadlsstorage1.dfs.core.windows.net/dim_patient'
TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'false',
  'delta.minReaderVersion' = '1',
  'delta.minWriterVersion' = '2',
  'hdp.snapshot' = 'readmissions_v1');
