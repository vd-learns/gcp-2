-- Each customer must have exactly one current snapshot version.

SELECT
    CustomerID
FROM {{ ref('snap_customers') }}
GROUP BY CustomerID
HAVING COUNTIF(dbt_valid_to IS NULL) != 1
