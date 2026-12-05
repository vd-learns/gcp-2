{{ config(materialized='table') }}

WITH customer_activity AS (

    SELECT
        f.customer_key,
        f.CustomerID,
        f.Currency,

        COUNT(*) AS transaction_count,
        SUM(f.transaction_value) AS total_transaction_value,

        MIN(f.transaction_date) AS first_transaction_date,
        MAX(f.transaction_date) AS last_transaction_date

    FROM {{ ref('fact_transactions') }} f

    GROUP BY
        f.customer_key,
        f.CustomerID,
        f.Currency
),

ranked AS (

    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY Currency
            ORDER BY
                total_transaction_value DESC,
                transaction_count DESC,
                CustomerID
        ) AS currency_rank

    FROM customer_activity
)

SELECT
    r.CustomerID,
    r.customer_key,

    CONCAT(c.FirstName, ' ', c.LastName) AS customer_name,

    r.Currency,
    r.transaction_count,
    r.total_transaction_value,
    r.first_transaction_date,
    r.last_transaction_date,
    r.currency_rank

FROM ranked r

LEFT JOIN {{ ref('dim_customer') }} c
    ON r.customer_key = c.customer_key

WHERE r.currency_rank <= 5