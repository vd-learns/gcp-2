{{ config(materialized='table') }}

WITH product_values AS (

    SELECT
        f.AccountTypeID,

        d.TypeName AS product_name,
        f.Currency,

        COUNT(*) AS transaction_count,
        SUM(f.transaction_value) AS gross_transaction_value

    FROM {{ ref('fact_transactions') }} f

    JOIN {{ ref('dim_accounttype') }} d
        ON f.AccountTypeID = d.AccountTypeID

    GROUP BY
        f.AccountTypeID,
        f.AccountTypeID,
        d.TypeName,
        f.Currency
)

SELECT
    AccountTypeID,
    product_name,
    Currency,
    transaction_count,
    gross_transaction_value,

    SAFE_DIVIDE(
        gross_transaction_value,
        SUM(gross_transaction_value) OVER (
            PARTITION BY Currency
        )
    ) * 100 AS transaction_value_contribution_pct

FROM product_values