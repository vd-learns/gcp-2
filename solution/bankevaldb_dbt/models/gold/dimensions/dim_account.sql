{{ config(materialized='table') }}

SELECT
    TO_HEX(SHA256(
        CONCAT(CAST(AccountID AS STRING), '|',
               CAST(dbt_valid_from AS STRING))
    )) AS account_key,

    AccountID,
    CustomerID,
    BranchID,
    AccountTypeID,
    SortCode,
    AccountNumber,
    OpenDate,
    CloseDate,
    Status,
    CurrentBalance,

    dbt_valid_from AS effective_from,
    dbt_valid_to AS effective_to,
    dbt_valid_to IS NULL AS is_current

FROM {{ ref('snap_accounts') }}