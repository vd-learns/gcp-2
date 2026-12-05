{{ config(
    materialized='table',
    schema='control_vd_learns'
) }}

WITH customer_source AS (
    SELECT *
    FROM {{ source('bankevaldb_bronze', 'customers') }}
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY COALESCE(
            NULLIF(TRIM(CustomerID), ''),
            CONCAT('__MISSING__', _source_file, '#',
                   CAST(_source_record_number AS STRING))
        )
        ORDER BY _ingestion_timestamp DESC,
                 _batch_id DESC,
                 _source_record_number DESC
    ) = 1
),

account_source AS (
    SELECT *
    FROM {{ source('bankevaldb_bronze', 'accounts') }}
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY COALESCE(
            NULLIF(TRIM(AccountID), ''),
            CONCAT('__MISSING__', _source_file, '#',
                   CAST(_source_record_number AS STRING))
        )
        ORDER BY _ingestion_timestamp DESC,
                 _batch_id DESC,
                 _source_record_number DESC
    ) = 1
),

accounttype_source AS (
    SELECT *
    FROM {{ source('bankevaldb_bronze', 'accounttypes') }}
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY COALESCE(
            NULLIF(TRIM(AccountTypeID), ''),
            CONCAT('__MISSING__', _source_file, '#',
                   CAST(_source_record_number AS STRING))
        )
        ORDER BY _ingestion_timestamp DESC,
                 _batch_id DESC,
                 _source_record_number DESC
    ) = 1
),

transaction_source AS (
    SELECT *
    FROM {{ source('bankevaldb_bronze', 'transactions') }}
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY COALESCE(
            NULLIF(TRIM(TransactionID), ''),
            CONCAT('__MISSING__', _source_file, '#',
                   CAST(_source_record_number AS STRING))
        )
        ORDER BY _ingestion_timestamp DESC,
                 _batch_id DESC,
                 _source_record_number DESC
    ) = 1
),

failures AS (

    -- CUSTOMERS
    SELECT
        'CUSTOMERS' AS entity_name,
        CAST(t.CustomerID AS STRING) AS business_key,
        'CUST001' AS rule_id,
        'ERROR' AS severity,
        'Missing customer key, required name, DOB, KYC status or CreatedDate.'
            AS reason,
        t._batch_id,
        t._source_file,
        t._source_record_number,
        t._ingestion_timestamp,
        TO_JSON_STRING(t) AS source_record_json
    FROM customer_source t
    WHERE NULLIF(TRIM(t.CustomerID), '') IS NULL
       OR NULLIF(TRIM(t.FirstName), '') IS NULL
       OR NULLIF(TRIM(t.LastName), '') IS NULL
       OR SAFE_CAST(
            SUBSTR(NULLIF(TRIM(t.DateOfBirth), ''), 1, 10) AS DATE
          ) IS NULL
       OR NULLIF(TRIM(t.KYCStatus), '') IS NULL
       OR SAFE_CAST(
            SUBSTR(NULLIF(TRIM(t.CreatedDate), ''), 1, 10) AS DATE
          ) IS NULL

    UNION ALL

    -- ACCOUNTTYPES
    SELECT
        'ACCOUNTTYPES',
        CAST(t.AccountTypeID AS STRING),
        'AT001',
        'ERROR',
        'Missing AccountTypeID or invalid numeric account-type attributes.',
        t._batch_id,
        t._source_file,
        t._source_record_number,
        t._ingestion_timestamp,
        TO_JSON_STRING(t)
    FROM accounttype_source t
    WHERE NULLIF(TRIM(t.AccountTypeID), '') IS NULL
       OR SAFE_CAST(NULLIF(TRIM(t.InterestRate), '') AS NUMERIC) IS NULL
       OR SAFE_CAST(NULLIF(TRIM(t.MinBalance), '') AS NUMERIC) IS NULL
       OR SAFE_CAST(NULLIF(TRIM(t.OverdraftLimit), '') AS NUMERIC) IS NULL

    UNION ALL

    -- ACCOUNTS
    SELECT
        'ACCOUNTS',
        CAST(t.AccountID AS STRING),
        'ACC001',
        'ERROR',
        'Missing or invalid account attributes, foreign key or status/CloseDate combination.',
        t._batch_id,
        t._source_file,
        t._source_record_number,
        t._ingestion_timestamp,
        TO_JSON_STRING(t)
    FROM account_source t
    WHERE NULLIF(TRIM(t.AccountID), '') IS NULL
       OR NULLIF(TRIM(t.CustomerID), '') IS NULL
       OR NULLIF(TRIM(t.BranchID), '') IS NULL
       OR NULLIF(TRIM(t.AccountTypeID), '') IS NULL
       OR SAFE_CAST(
            SUBSTR(NULLIF(TRIM(t.OpenDate), ''), 1, 10) AS DATE
          ) IS NULL
       OR SAFE_CAST(NULLIF(TRIM(t.CurrentBalance), '') AS NUMERIC) IS NULL

       OR NOT EXISTS (
            SELECT 1
            FROM {{ ref('slv_customers') }} c
            WHERE c.CustomerID = TRIM(t.CustomerID)
       )

       OR NOT EXISTS (
            SELECT 1
            FROM {{ ref('slv_accounttypes') }} AS acct_type
            WHERE acct_type.AccountTypeID = TRIM(t.AccountTypeID)
       )

       OR NOT EXISTS (
            SELECT 1
            FROM {{ source('bankevaldb_bronze', 'branches') }} b
            WHERE TRIM(b.BranchID) = TRIM(t.BranchID)
       )

       OR COALESCE(UPPER(TRIM(t.Status)), '')
            NOT IN ('ACTIVE', 'DORMANT', 'CLOSED')

       OR (
            UPPER(TRIM(t.Status)) IN ('ACTIVE', 'DORMANT')
            AND NULLIF(TRIM(t.CloseDate), '') IS NOT NULL
       )

       OR (
            UPPER(TRIM(t.Status)) = 'CLOSED'
            AND (
                SAFE_CAST(
                    SUBSTR(NULLIF(TRIM(t.CloseDate), ''), 1, 10) AS DATE
                ) IS NULL
                OR SAFE_CAST(
                    SUBSTR(NULLIF(TRIM(t.CloseDate), ''), 1, 10) AS DATE
                ) < SAFE_CAST(
                    SUBSTR(NULLIF(TRIM(t.OpenDate), ''), 1, 10) AS DATE
                )
            )
       )

    UNION ALL

    -- TRANSACTIONS
    SELECT
        'TRANSACTIONS',
        CAST(t.TransactionID AS STRING),
        'TXN001',
        'ERROR',
        'Missing or invalid transaction attributes, foreign key or account-lifetime violation.',
        t._batch_id,
        t._source_file,
        t._source_record_number,
        t._ingestion_timestamp,
        TO_JSON_STRING(t)
    FROM transaction_source t

    LEFT JOIN {{ ref('slv_accounts') }} a
        ON a.AccountID = TRIM(t.AccountID)

    WHERE NULLIF(TRIM(t.TransactionID), '') IS NULL
       OR NULLIF(TRIM(t.AccountID), '') IS NULL
       OR NULLIF(TRIM(t.TransactionTypeID), '') IS NULL
       OR SAFE_CAST(
            NULLIF(TRIM(t.TransactionDateTime), '') AS TIMESTAMP
          ) IS NULL
       OR SAFE_CAST(NULLIF(TRIM(t.Amount), '') AS NUMERIC) IS NULL
       OR SAFE_CAST(NULLIF(TRIM(t.BalanceAfter), '') AS NUMERIC) IS NULL
       OR NULLIF(TRIM(t.Currency), '') IS NULL

       OR a.AccountID IS NULL

       OR NOT EXISTS (
            SELECT 1
            FROM {{ source('bankevaldb_bronze', 'transactiontypes') }} tt
            WHERE TRIM(tt.TransactionTypeID) = TRIM(t.TransactionTypeID)
       )

       OR (
            NULLIF(TRIM(t.EmployeeID), '') IS NOT NULL
            AND NOT EXISTS (
                SELECT 1
                FROM {{ source('bankevaldb_bronze', 'employees') }} e
                WHERE TRIM(e.EmployeeID) = TRIM(t.EmployeeID)
            )
       )

       OR (
            a.AccountID IS NOT NULL
            AND (
                DATE(SAFE_CAST(
                    NULLIF(TRIM(t.TransactionDateTime), '') AS TIMESTAMP
                )) < a.OpenDate

                OR (
                    a.CloseDate IS NOT NULL
                    AND DATE(SAFE_CAST(
                        NULLIF(TRIM(t.TransactionDateTime), '') AS TIMESTAMP
                    )) > a.CloseDate
                )
            )
       )
)

SELECT
    entity_name,
    business_key,
    rule_id,
    severity,
    reason,
    _batch_id,
    _source_file,
    _source_record_number,
    _ingestion_timestamp,
    source_record_json,
    CURRENT_TIMESTAMP() AS dq_detected_at
FROM failures
