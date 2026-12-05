-- Each account must have exactly one current snapshot version.

SELECT
    AccountID
FROM {{ ref('snap_accounts') }}
GROUP BY AccountID
HAVING COUNTIF(dbt_valid_to IS NULL) != 1
