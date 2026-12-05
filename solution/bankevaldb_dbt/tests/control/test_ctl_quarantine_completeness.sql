-- Fail only when a quarantine record is missing identifying details.
SELECT *
FROM {{ ref('ctl_quarantine') }}
WHERE entity_name IS NULL
   OR rule_id IS NULL
   OR _batch_id IS NULL
   OR _source_file IS NULL
   OR _source_record_number IS NULL
