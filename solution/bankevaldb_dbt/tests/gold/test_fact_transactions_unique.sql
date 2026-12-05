-- Each source TransactionID should appear at most once in the Gold fact.

SELECT
    TransactionID
FROM {{ ref('fact_transactions') }}
GROUP BY TransactionID
HAVING COUNT(*) > 1
