-- A closed account must have a close date.
-- An account that is not closed must not have a close date.
-- If the source uses additional status values, confirm this rule before running.

SELECT
    AccountID,
    Status,
    CloseDate
FROM {{ ref('slv_accounts') }}
WHERE
    (LOWER(TRIM(Status)) = 'closed' AND CloseDate IS NULL)
    OR
    (LOWER(TRIM(Status)) != 'closed' AND CloseDate IS NOT NULL)
