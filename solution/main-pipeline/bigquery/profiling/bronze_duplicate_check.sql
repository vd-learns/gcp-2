
WITH duplicate_keys AS (

    SELECT 'branches' AS table_name,
           CAST(BranchID AS STRING) AS primary_key,
           COUNT(*) AS duplicate_count
    FROM `vd-learns-hackathon.bronze_vd_learns.branches`
    GROUP BY BranchID
    HAVING COUNT(*) > 1

    UNION ALL

    SELECT 'employees', CAST(EmployeeID AS STRING), COUNT(*)
    FROM `vd-learns-hackathon.bronze_vd_learns.employees`
    GROUP BY EmployeeID
    HAVING COUNT(*) > 1

    UNION ALL

    SELECT 'customers', CAST(CustomerID AS STRING), COUNT(*)
    FROM `vd-learns-hackathon.bronze_vd_learns.customers`
    GROUP BY CustomerID
    HAVING COUNT(*) > 1

    UNION ALL

    SELECT 'accounttypes', CAST(AccountTypeID AS STRING), COUNT(*)
    FROM `vd-learns-hackathon.bronze_vd_learns.accounttypes`
    GROUP BY AccountTypeID
    HAVING COUNT(*) > 1

    UNION ALL

    SELECT 'accounts', CAST(AccountID AS STRING), COUNT(*)
    FROM `vd-learns-hackathon.bronze_vd_learns.accounts`
    GROUP BY AccountID
    HAVING COUNT(*) > 1

    UNION ALL

    SELECT 'cards', CAST(CardID AS STRING), COUNT(*)
    FROM `vd-learns-hackathon.bronze_vd_learns.cards`
    GROUP BY CardID
    HAVING COUNT(*) > 1

    UNION ALL

    SELECT 'transactiontypes',
           CAST(TransactionTypeID AS STRING), COUNT(*)
    FROM `vd-learns-hackathon.bronze_vd_learns.transactiontypes`
    GROUP BY TransactionTypeID
    HAVING COUNT(*) > 1

    UNION ALL

    SELECT 'transactions', CAST(TransactionID AS STRING), COUNT(*)
    FROM `vd-learns-hackathon.bronze_vd_learns.transactions`
    GROUP BY TransactionID
    HAVING COUNT(*) > 1

    UNION ALL

    SELECT 'loans', CAST(LoanID AS STRING), COUNT(*)
    FROM `vd-learns-hackathon.bronze_vd_learns.loans`
    GROUP BY LoanID
    HAVING COUNT(*) > 1

    UNION ALL

    SELECT 'loanpayments', CAST(PaymentID AS STRING), COUNT(*)
    FROM `vd-learns-hackathon.bronze_vd_learns.loanpayments`
    GROUP BY PaymentID
    HAVING COUNT(*) > 1
)

SELECT *
FROM duplicate_keys
ORDER BY table_name, primary_key;
