{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='AccountTypeID'
) }}

WITH source_window AS (
    SELECT *
    FROM {{ source('bankevaldb_bronze', 'accounttypes') }}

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
        NULLIF(TRIM(AccountTypeID), '') AS AccountTypeID,
        NULLIF(TRIM(TypeName), '') AS TypeName,
        SAFE_CAST(NULLIF(TRIM(InterestRate), '') AS NUMERIC) AS InterestRate,
        SAFE_CAST(NULLIF(TRIM(MinBalance), '') AS NUMERIC) AS MinBalance,
        SAFE_CAST(NULLIF(TRIM(OverdraftLimit), '') AS NUMERIC) AS OverdraftLimit,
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
    WHERE AccountTypeID IS NOT NULL
      AND InterestRate IS NOT NULL
      AND MinBalance IS NOT NULL
      AND OverdraftLimit IS NOT NULL
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY AccountTypeID
        ORDER BY _ingestion_timestamp DESC,
                 _ingestion_date DESC,
                 _batch_id DESC,
                 _source_record_number DESC
    ) = 1
)

SELECT * FROM latest_valid
