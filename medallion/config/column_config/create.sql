CREATE TABLE databricks_ac.config.column_config (
  table_name STRING COLLATE UTF8_BINARY,
  ordinal INT,
  source_column STRING COLLATE UTF8_BINARY,
  target_column STRING COLLATE UTF8_BINARY,
  target_datatype STRING COLLATE UTF8_BINARY,
  transformation STRING COLLATE UTF8_BINARY,
  is_active BOOLEAN)
USING delta
CLUSTER BY AUTO
TBLPROPERTIES (
  'delta.checkpointPolicy' = 'v2',
  'delta.enableDeletionVectors' = 'true',
  'delta.enableInCommitTimestamps' = 'true',
  'delta.enableRowTracking' = 'true',
  'delta.feature.appendOnly' = 'supported',
  'delta.feature.catalogManaged' = 'supported',
  'delta.feature.deletionVectors' = 'supported',
  'delta.feature.inCommitTimestamp' = 'supported',
  'delta.feature.invariants' = 'supported',
  'delta.feature.rowTracking' = 'supported',
  'delta.feature.v2Checkpoint' = 'supported',
  'delta.feature.vacuumProtocolCheck' = 'supported',
  'delta.parquet.compression.codec' = 'zstd',
  'delta.parquet.format.version' = '2.12.0');
