-- A transaction must not occur before its account opens
-- or after its account closes.

SELECT
    t.TransactionID,
    t.AccountID,
    t.TransactionDateTime,
    a.OpenDate,
    a.CloseDate
FROM {{ ref('slv_transactions') }} AS t
INNER JOIN {{ ref('slv_accounts') }} AS a
    ON t.AccountID = a.AccountID
WHERE
    DATE(t.TransactionDateTime) < a.OpenDate
    OR (
        a.CloseDate IS NOT NULL
        AND DATE(t.TransactionDateTime) > a.CloseDate
    )
