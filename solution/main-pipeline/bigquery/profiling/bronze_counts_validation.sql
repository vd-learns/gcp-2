
WITH expected_counts AS (
    SELECT 'branches' AS table_name, 8 AS expected_count UNION ALL
    SELECT 'employees', 30 UNION ALL
    SELECT 'customers', 368 UNION ALL
    SELECT 'accounttypes', 5 UNION ALL
    SELECT 'accounts', 480 UNION ALL
    SELECT 'cards', 336 UNION ALL
    SELECT 'transactiontypes', 10 UNION ALL
    SELECT 'transactions', 12985 UNION ALL
    SELECT 'loans', 110 UNION ALL
    SELECT 'loanpayments', 1138
),

actual_counts AS (
    SELECT 'branches' AS table_name, COUNT(*) AS actual_count
    FROM `vd-learns-hackathon.bronze_vd_learns.branches`

    UNION ALL
    SELECT 'employees', COUNT(*)
    FROM `vd-learns-hackathon.bronze_vd_learns.employees`

    UNION ALL
    SELECT 'customers', COUNT(*)
    FROM `vd-learns-hackathon.bronze_vd_learns.customers`

    UNION ALL
    SELECT 'accounttypes', COUNT(*)
    FROM `vd-learns-hackathon.bronze_vd_learns.accounttypes`

    UNION ALL
    SELECT 'accounts', COUNT(*)
    FROM `vd-learns-hackathon.bronze_vd_learns.accounts`

    UNION ALL
    SELECT 'cards', COUNT(*)
    FROM `vd-learns-hackathon.bronze_vd_learns.cards`

    UNION ALL
    SELECT 'transactiontypes', COUNT(*)
    FROM `vd-learns-hackathon.bronze_vd_learns.transactiontypes`

    UNION ALL
    SELECT 'transactions', COUNT(*)
    FROM `vd-learns-hackathon.bronze_vd_learns.transactions`

    UNION ALL
    SELECT 'loans', COUNT(*)
    FROM `vd-learns-hackathon.bronze_vd_learns.loans`

    UNION ALL
    SELECT 'loanpayments', COUNT(*)
    FROM `vd-learns-hackathon.bronze_vd_learns.loanpayments`
)

SELECT
    e.table_name,
    e.expected_count,
    a.actual_count,
    a.actual_count - e.expected_count AS count_difference,
    CASE
        WHEN a.actual_count = e.expected_count THEN 'PASS'
        ELSE 'FAIL'
    END AS validation_status
FROM expected_counts e
JOIN actual_counts a
    ON e.table_name = a.table_name
ORDER BY e.table_name;
