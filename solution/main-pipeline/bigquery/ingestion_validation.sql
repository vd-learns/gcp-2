
-- = Verify the batch audit

SELECT
  batch_id,
  status,
  started_at,
  ended_at,
  source_record_count,
  appended_record_count,
  quarantined_record_count,
  message
FROM `vd-learns-hackathon.control_vd_learns.ingestion_batch_audit`
WHERE batch_id = 'DAY0_BASELINE';

-- = Verify the entity audit

SELECT *
FROM `vd-learns-hackathon.control_vd_learns.ingestion_entity_audit`
WHERE batch_id = 'DAY0_BASELINE'
ORDER BY entity_name;

-- ==============================================================
SELECT 'ingestion_batch_audit' AS table_name, COUNT(*) AS row_count
FROM `vd-learns-hackathon.control_vd_learns.ingestion_batch_audit`

UNION ALL

SELECT 'ingestion_entity_audit', COUNT(*)
FROM `vd-learns-hackathon.control_vd_learns.ingestion_entity_audit`

UNION ALL

SELECT 'ingestion_quarantine', COUNT(*)
FROM `vd-learns-hackathon.control_vd_learns.ingestion_quarantine`;