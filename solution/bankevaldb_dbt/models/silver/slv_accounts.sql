{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='AccountID'
) }}

WITH source_window AS (
    SELECT *
    FROM {{ source('bankevaldb_bronze', 'accounts') }}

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
        NULLIF(TRIM(AccountID), '') AS AccountID,
        NULLIF(TRIM(CustomerID), '') AS CustomerID,
        NULLIF(TRIM(BranchID), '') AS BranchID,
        NULLIF(TRIM(AccountTypeID), '') AS AccountTypeID,
        NULLIF(TRIM(SortCode), '') AS SortCode,
        NULLIF(TRIM(AccountNumber), '') AS AccountNumber,
        SAFE_CAST(SUBSTR(NULLIF(TRIM(OpenDate), ''), 1, 10) AS DATE) AS OpenDate,
        SAFE_CAST(SUBSTR(NULLIF(TRIM(CloseDate), ''), 1, 10) AS DATE) AS CloseDate,
        NULLIF(UPPER(TRIM(Status)), '') AS Status,
        SAFE_CAST(NULLIF(TRIM(CurrentBalance), '') AS NUMERIC) AS CurrentBalance,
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
    WHERE AccountID IS NOT NULL
      AND CustomerID IS NOT NULL
      AND BranchID IS NOT NULL
      AND AccountTypeID IS NOT NULL
      AND OpenDate IS NOT NULL
      AND CurrentBalance IS NOT NULL
      AND Status IN ('ACTIVE', 'DORMANT', 'CLOSED')
      AND (
            (Status IN ('ACTIVE', 'DORMANT') AND CloseDate IS NULL)
            OR
            (Status = 'CLOSED' AND CloseDate IS NOT NULL AND CloseDate >= OpenDate)
          )
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY AccountID
        ORDER BY _ingestion_timestamp DESC,
                 _ingestion_date DESC,
                 _batch_id DESC,
                 _source_record_number DESC
    ) = 1
)

SELECT * FROM latest_valid
