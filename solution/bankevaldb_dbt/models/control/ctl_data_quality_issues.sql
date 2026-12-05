{{ config(
    materialized='table',
    schema='control_vd_learns'
) }}

WITH customer_source AS (
    SELECT *
    FROM {{ source('bankevaldb_bronze', 'customers') }}
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY COALESCE(
            NULLIF(TRIM(CustomerID), ''),
            CONCAT('__MISSING__', _source_file, '#',
                   CAST(_source_record_number AS STRING))
        )
        ORDER BY _ingestion_timestamp DESC,
                 _batch_id DESC,
                 _source_record_number DESC
    ) = 1
),

account_source AS (
    SELECT *
    FROM {{ source('bankevaldb_bronze', 'accounts') }}
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY COALESCE(
            NULLIF(TRIM(AccountID), ''),
            CONCAT('__MISSING__', _source_file, '#',
                   CAST(_source_record_number AS STRING))
        )
        ORDER BY _ingestion_timestamp DESC,
                 _batch_id DESC,
                 _source_record_number DESC
    ) = 1
),

warnings AS (

    -- Missing customer email: warning, not quarantine
    SELECT
        'CUSTOMERS' AS entity_name,
        CustomerID AS business_key,
        'CUST_EMAIL_MISSING' AS rule_id,
        'WARNING' AS severity,
        'Customer email is blank; record retained in Silver.' AS reason,
        _batch_id,
        _source_file,
        _source_record_number,
        _ingestion_timestamp,
        TO_JSON_STRING(t) AS source_record_json
    FROM customer_source t
    WHERE NULLIF(TRIM(Email), '') IS NULL

    UNION ALL

    -- Missing customer phone: warning, not quarantine
    SELECT
        'CUSTOMERS',
        CustomerID,
        'CUST_PHONE_MISSING',
        'WARNING',
        'Customer phone is blank; record retained in Silver.',
        _batch_id,
        _source_file,
        _source_record_number,
        _ingestion_timestamp,
        TO_JSON_STRING(t)
    FROM customer_source t
    WHERE NULLIF(TRIM(Phone), '') IS NULL

    UNION ALL

    -- Account SortCode and Branch SortCodePrefix consistency
    SELECT
        'ACCOUNTS',
        a.AccountID,
        'ACC_SORT_CODE_PREFIX_MISMATCH',
        'WARNING',
        'Account SortCode does not begin with the linked branch SortCodePrefix.',
        a._batch_id,
        a._source_file,
        a._source_record_number,
        a._ingestion_timestamp,
        TO_JSON_STRING(a)
    FROM account_source a
    JOIN {{ source('bankevaldb_bronze', 'branches') }} b
        ON TRIM(a.BranchID) = TRIM(b.BranchID)
    WHERE NULLIF(TRIM(a.SortCode), '') IS NOT NULL
      AND NULLIF(TRIM(b.SortCodePrefix), '') IS NOT NULL
      AND NOT STARTS_WITH(
          TRIM(a.SortCode),
          TRIM(b.SortCodePrefix)
      )
)

SELECT
    entity_name,
    business_key,
    rule_id,
    severity,
    reason,
    _batch_id,
    _source_file,
    _source_record_number,
    _ingestion_timestamp,
    source_record_json,
    CURRENT_TIMESTAMP() AS dq_detected_at
FROM warnings

UNION ALL

SELECT
    entity_name,
    business_key,
    rule_id,
    severity,
    reason,
    _batch_id,
    _source_file,
    _source_record_number,
    _ingestion_timestamp,
    source_record_json,
    dq_detected_at
FROM {{ ref('ctl_quarantine') }}
