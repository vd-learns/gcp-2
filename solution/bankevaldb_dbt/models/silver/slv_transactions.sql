{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='TransactionID'
) }}

WITH source_window AS (
    SELECT *
    FROM {{ source('bankevaldb_bronze', 'transactions') }}

    {% if is_incremental() %}
    WHERE _ingestion_timestamp >= TIMESTAMP_SUB(
        (
            SELECT COALESCE(
                MAX(_ingestion_timestamp),
                TIMESTAMP '1970-01-01 00:00:00+00'
            )
            FROM {{ this }}
        ),
        INTERVAL 1 DAY
    )
    {% endif %}
),

typed AS (
    SELECT
        NULLIF(TRIM(TransactionID), '') AS TransactionID,
        NULLIF(TRIM(AccountID), '') AS AccountID,
        NULLIF(TRIM(TransactionTypeID), '') AS TransactionTypeID,
        SAFE_CAST(NULLIF(TRIM(TransactionDateTime), '') AS TIMESTAMP) AS TransactionDateTime,
        SAFE_CAST(NULLIF(TRIM(Amount), '') AS NUMERIC) AS Amount,
        NULLIF(UPPER(TRIM(Currency)), '') AS Currency,
        NULLIF(TRIM(Channel), '') AS Channel,
        NULLIF(TRIM(MerchantCategory), '') AS MerchantCategory,
        NULLIF(TRIM(Description), '') AS Description,
        SAFE_CAST(NULLIF(TRIM(BalanceAfter), '') AS NUMERIC) AS BalanceAfter,
        NULLIF(TRIM(EmployeeID), '') AS EmployeeID,
        _source_record_number,
        _source_system,
        _batch_id,
        _source_file,
        _source_file_fingerprint,
        _ingestion_timestamp,
        _ingestion_date
    FROM source_window
),

latest_valid AS (
    SELECT *
    FROM typed
    WHERE TransactionID IS NOT NULL
      AND AccountID IS NOT NULL
      AND TransactionTypeID IS NOT NULL
      AND TransactionDateTime IS NOT NULL
      AND Amount IS NOT NULL
      AND Currency IS NOT NULL
      AND BalanceAfter IS NOT NULL
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY TransactionID
        ORDER BY _ingestion_timestamp DESC,
                 _ingestion_date DESC,
                 _batch_id DESC,
                 _source_record_number DESC
    ) = 1
)

-- AccountID, TransactionTypeID and optional EmployeeID references,
-- plus account-lifetime validation, belong in Control.
SELECT * FROM latest_valid
