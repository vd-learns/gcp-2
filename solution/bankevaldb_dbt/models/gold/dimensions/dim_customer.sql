{{ config(materialized='table') }}

SELECT
    TO_HEX(SHA256(
        CONCAT(CAST(CustomerID AS STRING), '|',
               CAST(dbt_valid_from AS STRING))
    )) AS customer_key,

    CustomerID,
    FirstName,
    LastName,
    DateOfBirth,
    NationalInsuranceNumber,
    Email,
    Phone,
    AddressLine1,
    Town,
    County,
    PostCode,
    CustomerSegment,
    KYCStatus,
    CreatedDate,

    dbt_valid_from AS effective_from,
    dbt_valid_to AS effective_to,
    dbt_valid_to IS NULL AS is_current

FROM {{ ref('snap_customers') }}