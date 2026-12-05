{{ config(materialized='table') }}

SELECT
    AccountTypeID,
    TypeName,
    InterestRate,
    MinBalance,
    OverdraftLimit
FROM {{ ref('slv_accounttypes') }}