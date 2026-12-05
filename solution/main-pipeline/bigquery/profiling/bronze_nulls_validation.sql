
WITH null_checks AS (

    -- BRANCHES
    SELECT 'branches' AS table_name, 'BranchID' AS column_name,
           COUNTIF(BranchID IS NULL OR TRIM(BranchID) = '') AS null_count
    FROM `vd-learns-hackathon.bronze_vd_learns.branches`

    UNION ALL
    SELECT 'branches', 'BranchName',
           COUNTIF(BranchName IS NULL OR TRIM(BranchName) = '')
    FROM `vd-learns-hackathon.bronze_vd_learns.branches`

    UNION ALL
    SELECT 'branches', 'SortCodePrefix',
           COUNTIF(SortCodePrefix IS NULL OR TRIM(SortCodePrefix) = '')
    FROM `vd-learns-hackathon.bronze_vd_learns.branches`

    -- EMPLOYEES
    UNION ALL
    SELECT 'employees', 'EmployeeID',
           COUNTIF(EmployeeID IS NULL OR TRIM(EmployeeID) = '')
    FROM `vd-learns-hackathon.bronze_vd_learns.employees`

    UNION ALL
    SELECT 'employees', 'BranchID',
           COUNTIF(BranchID IS NULL OR TRIM(BranchID) = '')
    FROM `vd-learns-hackathon.bronze_vd_learns.employees`

    UNION ALL
    SELECT 'employees', 'FirstName',
           COUNTIF(FirstName IS NULL OR TRIM(FirstName) = '')
    FROM `vd-learns-hackathon.bronze_vd_learns.employees`

    -- CUSTOMERS
    UNION ALL
    SELECT 'customers', 'CustomerID',
           COUNTIF(CustomerID IS NULL OR TRIM(CustomerID) = '')
    FROM `vd-learns-hackathon.bronze_vd_learns.customers`

    UNION ALL
    SELECT 'customers', 'FirstName',
           COUNTIF(FirstName IS NULL OR TRIM(FirstName) = '')
    FROM `vd-learns-hackathon.bronze_vd_learns.customers`

    UNION ALL
    SELECT 'customers', 'LastName',
           COUNTIF(LastName IS NULL OR TRIM(LastName) = '')
    FROM `vd-learns-hackathon.bronze_vd_learns.customers`

    UNION ALL
    SELECT 'customers', 'NationalInsuranceNumber',
           COUNTIF(NationalInsuranceNumber IS NULL OR TRIM(NationalInsuranceNumber) = '')
    FROM `vd-learns-hackathon.bronze_vd_learns.customers`

    UNION ALL
    SELECT 'customers', 'KYCStatus',
           COUNTIF(KYCStatus IS NULL OR TRIM(KYCStatus) = '')
    FROM `vd-learns-hackathon.bronze_vd_learns.customers`

    -- ACCOUNTTYPES
    UNION ALL
    SELECT 'accounttypes', 'AccountTypeID',
           COUNTIF(AccountTypeID IS NULL OR TRIM(AccountTypeID) = '')
    FROM `vd-learns-hackathon.bronze_vd_learns.accounttypes`

    UNION ALL
    SELECT 'accounttypes', 'TypeName',
           COUNTIF(TypeName IS NULL OR TRIM(TypeName) = '')
    FROM `vd-learns-hackathon.bronze_vd_learns.accounttypes`

    -- ACCOUNTS
    UNION ALL
    SELECT 'accounts', 'AccountID',
           COUNTIF(AccountID IS NULL OR TRIM(AccountID) = '')
    FROM `vd-learns-hackathon.bronze_vd_learns.accounts`

    UNION ALL
    SELECT 'accounts', 'CustomerID',
           COUNTIF(CustomerID IS NULL OR TRIM(CustomerID) = '')
    FROM `vd-learns-hackathon.bronze_vd_learns.accounts`

    UNION ALL
    SELECT 'accounts', 'BranchID',
           COUNTIF(BranchID IS NULL OR TRIM(BranchID) = '')
    FROM `vd-learns-hackathon.bronze_vd_learns.accounts`

    UNION ALL
    SELECT 'accounts', 'AccountTypeID',
           COUNTIF(AccountTypeID IS NULL OR TRIM(AccountTypeID) = '')
    FROM `vd-learns-hackathon.bronze_vd_learns.accounts`

    UNION ALL
    SELECT 'accounts', 'AccountNumber',
           COUNTIF(AccountNumber IS NULL OR TRIM(AccountNumber) = '')
    FROM `vd-learns-hackathon.bronze_vd_learns.accounts`

    -- CARDS
    UNION ALL
    SELECT 'cards', 'CardID',
           COUNTIF(CardID IS NULL OR TRIM(CardID) = '')
    FROM `vd-learns-hackathon.bronze_vd_learns.cards`

    UNION ALL
    SELECT 'cards', 'AccountID',
           COUNTIF(AccountID IS NULL OR TRIM(AccountID) = '')
    FROM `vd-learns-hackathon.bronze_vd_learns.cards`

    -- TRANSACTIONTYPES
    UNION ALL
    SELECT 'transactiontypes', 'TransactionTypeID',
           COUNTIF(TransactionTypeID IS NULL OR TRIM(TransactionTypeID) = '')
    FROM `vd-learns-hackathon.bronze_vd_learns.transactiontypes`

    UNION ALL
    SELECT 'transactiontypes', 'TypeName',
           COUNTIF(TypeName IS NULL OR TRIM(TypeName) = '')
    FROM `vd-learns-hackathon.bronze_vd_learns.transactiontypes`

    -- TRANSACTIONS
    UNION ALL
    SELECT 'transactions', 'TransactionID',
           COUNTIF(TransactionID IS NULL OR TRIM(TransactionID) = '')
    FROM `vd-learns-hackathon.bronze_vd_learns.transactions`

    UNION ALL
    SELECT 'transactions', 'AccountID',
           COUNTIF(AccountID IS NULL OR TRIM(AccountID) = '')
    FROM `vd-learns-hackathon.bronze_vd_learns.transactions`

    UNION ALL
    SELECT 'transactions', 'TransactionTypeID',
           COUNTIF(TransactionTypeID IS NULL OR TRIM(TransactionTypeID) = '')
    FROM `vd-learns-hackathon.bronze_vd_learns.transactions`

    UNION ALL
    SELECT 'transactions', 'Amount',
           COUNTIF(Amount IS NULL OR TRIM(Amount) = '')
    FROM `vd-learns-hackathon.bronze_vd_learns.transactions`

    UNION ALL
    SELECT 'transactions', 'TransactionDateTime',
           COUNTIF(TransactionDateTime IS NULL OR TRIM(TransactionDateTime) = '')
    FROM `vd-learns-hackathon.bronze_vd_learns.transactions`

    -- LOANS
    UNION ALL
    SELECT 'loans', 'LoanID',
           COUNTIF(LoanID IS NULL OR TRIM(LoanID) = '')
    FROM `vd-learns-hackathon.bronze_vd_learns.loans`

    UNION ALL
    SELECT 'loans', 'CustomerID',
           COUNTIF(CustomerID IS NULL OR TRIM(CustomerID) = '')
    FROM `vd-learns-hackathon.bronze_vd_learns.loans`

    UNION ALL
    SELECT 'loans', 'BranchID',
           COUNTIF(BranchID IS NULL OR TRIM(BranchID) = '')
    FROM `vd-learns-hackathon.bronze_vd_learns.loans`

    UNION ALL
    SELECT 'loans', 'PrincipalAmount',
           COUNTIF(PrincipalAmount IS NULL OR TRIM(PrincipalAmount) = '')
    FROM `vd-learns-hackathon.bronze_vd_learns.loans`

    -- LOANPAYMENTS
    UNION ALL
    SELECT 'loanpayments', 'PaymentID',
           COUNTIF(PaymentID IS NULL OR TRIM(PaymentID) = '')
    FROM `vd-learns-hackathon.bronze_vd_learns.loanpayments`

    UNION ALL
    SELECT 'loanpayments', 'LoanID',
           COUNTIF(LoanID IS NULL OR TRIM(LoanID) = '')
    FROM `vd-learns-hackathon.bronze_vd_learns.loanpayments`

    UNION ALL
    SELECT 'loanpayments', 'DueDate',
           COUNTIF(DueDate IS NULL OR TRIM(DueDate) = '')
    FROM `vd-learns-hackathon.bronze_vd_learns.loanpayments`

    UNION ALL
    SELECT 'loanpayments', 'AmountDue',
           COUNTIF(AmountDue IS NULL OR TRIM(AmountDue) = '')
    FROM `vd-learns-hackathon.bronze_vd_learns.loanpayments`
)

SELECT
    table_name,
    column_name,
    null_count,
    CASE
        WHEN null_count = 0 THEN 'PASS'
        ELSE 'FAIL'
    END AS validation_status
FROM null_checks
ORDER BY table_name, column_name;
