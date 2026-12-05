{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='CustomerID'
) }}

WITH source_window AS (
    SELECT *
    FROM {{ source('bankevaldb_bronze', 'customers') }}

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
        NULLIF(TRIM(CustomerID), '') AS CustomerID,
        NULLIF(TRIM(FirstName), '') AS FirstName,
        NULLIF(TRIM(LastName), '') AS LastName,
        SAFE_CAST(SUBSTR(NULLIF(TRIM(DateOfBirth), ''), 1, 10) AS DATE) AS DateOfBirth,
        NULLIF(UPPER(TRIM(NationalInsuranceNumber)), '') AS NationalInsuranceNumber,
        NULLIF(LOWER(TRIM(Email)), '') AS Email,
        NULLIF(TRIM(Phone), '') AS Phone,
        NULLIF(TRIM(AddressLine1), '') AS AddressLine1,
        NULLIF(TRIM(Town), '') AS Town,
        NULLIF(TRIM(County), '') AS County,
        NULLIF(UPPER(TRIM(PostCode)), '') AS PostCode,
        NULLIF(TRIM(CustomerSegment), '') AS CustomerSegment,
        NULLIF(UPPER(TRIM(KYCStatus)), '') AS KYCStatus,
        SAFE_CAST(SUBSTR(NULLIF(TRIM(CreatedDate), ''), 1, 10) AS DATE) AS CreatedDate,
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
    WHERE CustomerID IS NOT NULL
      AND FirstName IS NOT NULL
      AND LastName IS NOT NULL
      AND DateOfBirth IS NOT NULL
      AND KYCStatus IS NOT NULL
      AND CreatedDate IS NOT NULL
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY CustomerID
        ORDER BY _ingestion_timestamp DESC,
                 _ingestion_date DESC,
                 _batch_id DESC,
                 _source_record_number DESC
    ) = 1
)

-- Email and Phone are optional; missing values are handled as Control warnings.
SELECT * FROM latest_valid
