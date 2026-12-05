-- Step 1: Create dataset control_vd_learns in BigQuery first.
-- IMPORTANT: choose the SAME location as bronze_vd_learns.
-- Step 2: Run this script once to create the control tables and migrate existing audit history.

CREATE TABLE IF NOT EXISTS `vd-learns-hackathon.control_vd_learns.ingestion_batch_audit` (
  batch_id STRING NOT NULL,
  source_system STRING,
  source_file STRING,
  source_file_fingerprint STRING,
  status STRING,
  started_at TIMESTAMP,
  ended_at TIMESTAMP,
  source_record_count INT64,
  appended_record_count INT64,
  quarantined_record_count INT64,
  message STRING
);

CREATE TABLE IF NOT EXISTS `vd-learns-hackathon.control_vd_learns.ingestion_entity_audit` (
  batch_id STRING NOT NULL,
  entity_name STRING NOT NULL,
  source_count INT64,
  appended_count INT64,
  quarantined_count INT64,
  source_file_fingerprint STRING,
  ingestion_timestamp TIMESTAMP
);

CREATE TABLE IF NOT EXISTS `vd-learns-hackathon.control_vd_learns.ingestion_quarantine` (
  batch_id STRING,
  entity_name STRING,
  source_record_number INT64,
  source_file STRING,
  source_file_fingerprint STRING,
  rejection_reason STRING,
  raw_record STRING,
  quarantined_at TIMESTAMP
);
