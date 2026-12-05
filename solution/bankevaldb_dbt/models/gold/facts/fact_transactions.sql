{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key='TransactionID'
    )
}}

SELECT
    t.TransactionID,

    -- Business keys
    t.AccountID,
    a.CustomerID,
    a.AccountTypeID,

    -- Gold dimension keys
    a.account_key,
    c.customer_key,

    -- Transaction details
    t.TransactionTypeID,
    t.TransactionDateTime,
    DATE(t.TransactionDateTime) AS transaction_date,
    t.Amount AS transaction_amount,
    ABS(t.Amount) AS transaction_value,
    t.Currency,
    t.Channel,
    t.MerchantCategory,
    t.Description,
    t.BalanceAfter,
    t.EmployeeID,

    -- Source metadata
    t._batch_id,
    t._source_file,
    t._source_record_number,
    t._source_file_fingerprint,
    t._ingestion_timestamp,
    t._ingestion_date

FROM {{ ref('slv_transactions') }} t

LEFT JOIN {{ ref('dim_account') }} a
    ON t.AccountID = a.AccountID
   AND a.is_current = TRUE

LEFT JOIN {{ ref('dim_customer') }} c
    ON a.CustomerID = c.CustomerID
   AND c.is_current = TRUE

LEFT JOIN {{ ref('dim_accounttype') }} p
    ON a.AccountTypeID = p.AccountTypeID