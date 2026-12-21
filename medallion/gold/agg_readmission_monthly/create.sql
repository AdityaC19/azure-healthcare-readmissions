CREATE TABLE databricks_ac.gold.agg_readmission_monthly (
  discharge_month DATE,
  hospital_name STRING COLLATE UTF8_BINARY,
  payer_name STRING COLLATE UTF8_BINARY,
  condition_family STRING COLLATE UTF8_BINARY,
  index_stays BIGINT,
  readmissions_30d BIGINT,
  total_cost DECIMAL(28,2),
  avg_length_of_stay_days DOUBLE,
  readmission_rate DOUBLE)
USING delta
LOCATION 'abfss://gold@adiadlsstorage1.dfs.core.windows.net/agg_readmission_monthly'
TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'false',
  'delta.minReaderVersion' = '1',
  'delta.minWriterVersion' = '2',
  'hdp.snapshot' = 'readmissions_v1');
