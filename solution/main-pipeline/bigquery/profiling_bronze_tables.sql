-- ==============================================================
-- == Validate Counts
WITH validation AS (

  SELECT
    'branches' AS entity,
    8 AS expected_count,
    COUNT(*) AS actual_count,
    COUNTIF(BranchID IS NULL) AS null_pk_count,
    COUNTIF(BranchID IS NOT NULL) - COUNT(DISTINCT BranchID) AS duplicate_pk_count
  FROM `vd-learns-hackathon.bronze_vd_learns.branches`

  UNION ALL

  SELECT
    'employees', 30, COUNT(*),
    COUNTIF(EmployeeID IS NULL),
    COUNTIF(EmployeeID IS NOT NULL) - COUNT(DISTINCT EmployeeID)
  FROM `vd-learns-hackathon.bronze_vd_learns.employees`

  UNION ALL

  SELECT
    'customers', 368, COUNT(*),
    COUNTIF(CustomerID IS NULL),
    COUNTIF(CustomerID IS NOT NULL) - COUNT(DISTINCT CustomerID)
  FROM `vd-learns-hackathon.bronze_vd_learns.customers`

  UNION ALL

  SELECT
    'accounttypes', 5, COUNT(*),
    COUNTIF(AccountTypeID IS NULL),
    COUNTIF(AccountTypeID IS NOT NULL) - COUNT(DISTINCT AccountTypeID)
  FROM `vd-learns-hackathon.bronze_vd_learns.accounttypes`

  UNION ALL

  SELECT
    'accounts', 480, COUNT(*),
    COUNTIF(AccountID IS NULL),
    COUNTIF(AccountID IS NOT NULL) - COUNT(DISTINCT AccountID)
  FROM `vd-learns-hackathon.bronze_vd_learns.accounts`

  UNION ALL

  SELECT
    'cards', 336, COUNT(*),
    COUNTIF(CardID IS NULL),
    COUNTIF(CardID IS NOT NULL) - COUNT(DISTINCT CardID)
  FROM `vd-learns-hackathon.bronze_vd_learns.cards`

  UNION ALL

  SELECT
    'transactiontypes', 10, COUNT(*),
    COUNTIF(TransactionTypeID IS NULL),
    COUNTIF(TransactionTypeID IS NOT NULL) - COUNT(DISTINCT TransactionTypeID)
  FROM `vd-learns-hackathon.bronze_vd_learns.transactiontypes`

  UNION ALL

  SELECT
    'transactions', 12985, COUNT(*),
    COUNTIF(TransactionID IS NULL),
    COUNTIF(TransactionID IS NOT NULL) - COUNT(DISTINCT TransactionID)
  FROM `vd-learns-hackathon.bronze_vd_learns.transactions`

  UNION ALL

  SELECT
    'loans', 110, COUNT(*),
    COUNTIF(LoanID IS NULL),
    COUNTIF(LoanID IS NOT NULL) - COUNT(DISTINCT LoanID)
  FROM `vd-learns-hackathon.bronze_vd_learns.loans`

  UNION ALL

  SELECT
    'loanpayments', 1138, COUNT(*),
    COUNTIF(PaymentID IS NULL),
    COUNTIF(PaymentID IS NOT NULL) - COUNT(DISTINCT PaymentID)
  FROM `vd-learns-hackathon.bronze_vd_learns.loanpayments`
)

SELECT
  entity,
  expected_count,
  actual_count,
  actual_count - expected_count AS count_difference,
  null_pk_count,
  duplicate_pk_count,
  CASE
    WHEN actual_count != expected_count THEN 'COUNT_MISMATCH'
    WHEN null_pk_count > 0 THEN 'NULL_PRIMARY_KEY'
    WHEN duplicate_pk_count > 0 THEN 'DUPLICATE_PRIMARY_KEY'
    ELSE 'PASS'
  END AS validation_status
FROM validation
ORDER BY entity;

-- == Validate Duplicates

SELECT 'branches' AS entity, BranchID AS business_key, COUNT(*) AS occurrences
FROM `vd-learns-hackathon.bronze_vd_learns.branches`
GROUP BY BranchID HAVING COUNT(*) > 1

UNION ALL
SELECT 'employees', EmployeeID, COUNT(*)
FROM `vd-learns-hackathon.bronze_vd_learns.employees`
GROUP BY EmployeeID HAVING COUNT(*) > 1

UNION ALL
SELECT 'customers', CustomerID, COUNT(*)
FROM `vd-learns-hackathon.bronze_vd_learns.customers`
GROUP BY CustomerID HAVING COUNT(*) > 1

UNION ALL
SELECT 'accounttypes', AccountTypeID, COUNT(*)
FROM `vd-learns-hackathon.bronze_vd_learns.accounttypes`
GROUP BY AccountTypeID HAVING COUNT(*) > 1

UNION ALL
SELECT 'accounts', AccountID, COUNT(*)
FROM `vd-learns-hackathon.bronze_vd_learns.accounts`
GROUP BY AccountID HAVING COUNT(*) > 1

UNION ALL
SELECT 'cards', CardID, COUNT(*)
FROM `vd-learns-hackathon.bronze_vd_learns.cards`
GROUP BY CardID HAVING COUNT(*) > 1

UNION ALL
SELECT 'transactiontypes', TransactionTypeID, COUNT(*)
FROM `vd-learns-hackathon.bronze_vd_learns.transactiontypes`
GROUP BY TransactionTypeID HAVING COUNT(*) > 1

UNION ALL
SELECT 'transactions', TransactionID, COUNT(*)
FROM `vd-learns-hackathon.bronze_vd_learns.transactions`
GROUP BY TransactionID HAVING COUNT(*) > 1

UNION ALL
SELECT 'loans', LoanID, COUNT(*)
FROM `vd-learns-hackathon.bronze_vd_learns.loans`
GROUP BY LoanID HAVING COUNT(*) > 1

UNION ALL
SELECT 'loanpayments', PaymentID, COUNT(*)
FROM `vd-learns-hackathon.bronze_vd_learns.loanpayments`
GROUP BY PaymentID HAVING COUNT(*) > 1;

-- == Profiling Critical Columns

SELECT
  COUNT(*) AS total_customers,

  COUNTIF(
    Email IS NULL OR TRIM(Email) = ''
  ) AS missing_email,

  COUNTIF(
    Phone IS NULL OR TRIM(Phone) = ''
  ) AS missing_phone,

  COUNTIF(
    FirstName IS NULL OR TRIM(FirstName) = ''
  ) AS missing_first_name,

  COUNTIF(
    LastName IS NULL OR TRIM(LastName) = ''
  ) AS missing_last_name,

  COUNTIF(
    DateOfBirth IS NULL OR TRIM(DateOfBirth) = ''
  ) AS missing_dob,

  COUNTIF(
    KYCStatus IS NULL OR TRIM(KYCStatus) = ''
  ) AS missing_kyc_status

FROM `vd-learns-hackathon.bronze_vd_learns.customers`;

-- == Referencial Integrity Profiling

SELECT
  'EMPLOYEES.BranchID -> BRANCHES.BranchID' AS relationship,
  COUNTIF(NULLIF(TRIM(e.BranchID), '') IS NULL) AS missing_fk_count,
  COUNTIF(NULLIF(TRIM(e.BranchID), '') IS NOT NULL AND b.BranchID IS NULL) AS orphan_fk_count
FROM `vd-learns-hackathon.bronze_vd_learns.employees` e
LEFT JOIN `vd-learns-hackathon.bronze_vd_learns.branches` b
  ON TRIM(e.BranchID) = TRIM(b.BranchID)

UNION ALL

SELECT
  'EMPLOYEES.ManagerID -> EMPLOYEES.EmployeeID',
  COUNTIF(NULLIF(TRIM(e.ManagerID), '') IS NULL),
  COUNTIF(NULLIF(TRIM(e.ManagerID), '') IS NOT NULL AND m.EmployeeID IS NULL)
FROM `vd-learns-hackathon.bronze_vd_learns.employees` e
LEFT JOIN `vd-learns-hackathon.bronze_vd_learns.employees` m
  ON TRIM(e.ManagerID) = TRIM(m.EmployeeID)

UNION ALL

SELECT
  'ACCOUNTS.CustomerID -> CUSTOMERS.CustomerID',
  COUNTIF(NULLIF(TRIM(a.CustomerID), '') IS NULL),
  COUNTIF(NULLIF(TRIM(a.CustomerID), '') IS NOT NULL AND c.CustomerID IS NULL)
FROM `vd-learns-hackathon.bronze_vd_learns.accounts` a
LEFT JOIN `vd-learns-hackathon.bronze_vd_learns.customers` c
  ON TRIM(a.CustomerID) = TRIM(c.CustomerID)

UNION ALL

SELECT
  'ACCOUNTS.BranchID -> BRANCHES.BranchID',
  COUNTIF(NULLIF(TRIM(a.BranchID), '') IS NULL),
  COUNTIF(NULLIF(TRIM(a.BranchID), '') IS NOT NULL AND b.BranchID IS NULL)
FROM `vd-learns-hackathon.bronze_vd_learns.accounts` a
LEFT JOIN `vd-learns-hackathon.bronze_vd_learns.branches` b
  ON TRIM(a.BranchID) = TRIM(b.BranchID)

UNION ALL

SELECT
  'ACCOUNTS.AccountTypeID -> ACCOUNTTYPES.AccountTypeID',
  COUNTIF(NULLIF(TRIM(a.AccountTypeID), '') IS NULL),
  COUNTIF(NULLIF(TRIM(a.AccountTypeID), '') IS NOT NULL AND t.AccountTypeID IS NULL)
FROM `vd-learns-hackathon.bronze_vd_learns.accounts` a
LEFT JOIN `vd-learns-hackathon.bronze_vd_learns.accounttypes` t
  ON TRIM(a.AccountTypeID) = TRIM(t.AccountTypeID)

UNION ALL

SELECT
  'CARDS.AccountID -> ACCOUNTS.AccountID',
  COUNTIF(NULLIF(TRIM(c.AccountID), '') IS NULL),
  COUNTIF(NULLIF(TRIM(c.AccountID), '') IS NOT NULL AND a.AccountID IS NULL)
FROM `vd-learns-hackathon.bronze_vd_learns.cards` c
LEFT JOIN `vd-learns-hackathon.bronze_vd_learns.accounts` a
  ON TRIM(c.AccountID) = TRIM(a.AccountID)

UNION ALL

SELECT
  'TRANSACTIONS.AccountID -> ACCOUNTS.AccountID',
  COUNTIF(NULLIF(TRIM(t.AccountID), '') IS NULL),
  COUNTIF(NULLIF(TRIM(t.AccountID), '') IS NOT NULL AND a.AccountID IS NULL)
FROM `vd-learns-hackathon.bronze_vd_learns.transactions` t
LEFT JOIN `vd-learns-hackathon.bronze_vd_learns.accounts` a
  ON TRIM(t.AccountID) = TRIM(a.AccountID)

UNION ALL

SELECT
  'TRANSACTIONS.TransactionTypeID -> TRANSACTIONTYPES.TransactionTypeID',
  COUNTIF(NULLIF(TRIM(t.TransactionTypeID), '') IS NULL),
  COUNTIF(NULLIF(TRIM(t.TransactionTypeID), '') IS NOT NULL AND tt.TransactionTypeID IS NULL)
FROM `vd-learns-hackathon.bronze_vd_learns.transactions` t
LEFT JOIN `vd-learns-hackathon.bronze_vd_learns.transactiontypes` tt
  ON TRIM(t.TransactionTypeID) = TRIM(tt.TransactionTypeID)

UNION ALL

SELECT
  'TRANSACTIONS.EmployeeID -> EMPLOYEES.EmployeeID',
  COUNTIF(NULLIF(TRIM(t.EmployeeID), '') IS NULL),
  COUNTIF(NULLIF(TRIM(t.EmployeeID), '') IS NOT NULL AND e.EmployeeID IS NULL)
FROM `vd-learns-hackathon.bronze_vd_learns.transactions` t
LEFT JOIN `vd-learns-hackathon.bronze_vd_learns.employees` e
  ON TRIM(t.EmployeeID) = TRIM(e.EmployeeID)

UNION ALL

SELECT
  'LOANS.CustomerID -> CUSTOMERS.CustomerID',
  COUNTIF(NULLIF(TRIM(l.CustomerID), '') IS NULL),
  COUNTIF(NULLIF(TRIM(l.CustomerID), '') IS NOT NULL AND c.CustomerID IS NULL)
FROM `vd-learns-hackathon.bronze_vd_learns.loans` l
LEFT JOIN `vd-learns-hackathon.bronze_vd_learns.customers` c
  ON TRIM(l.CustomerID) = TRIM(c.CustomerID)

UNION ALL

SELECT
  'LOANS.BranchID -> BRANCHES.BranchID',
  COUNTIF(NULLIF(TRIM(l.BranchID), '') IS NULL),
  COUNTIF(NULLIF(TRIM(l.BranchID), '') IS NOT NULL AND b.BranchID IS NULL)
FROM `vd-learns-hackathon.bronze_vd_learns.loans` l
LEFT JOIN `vd-learns-hackathon.bronze_vd_learns.branches` b
  ON TRIM(l.BranchID) = TRIM(b.BranchID)

UNION ALL

SELECT
  'LOANPAYMENTS.LoanID -> LOANS.LoanID',
  COUNTIF(NULLIF(TRIM(p.LoanID), '') IS NULL),
  COUNTIF(NULLIF(TRIM(p.LoanID), '') IS NOT NULL AND l.LoanID IS NULL)
FROM `vd-learns-hackathon.bronze_vd_learns.loanpayments` p
LEFT JOIN `vd-learns-hackathon.bronze_vd_learns.loans` l
  ON TRIM(p.LoanID) = TRIM(l.LoanID)

ORDER BY relationship; 



-- == Date and timestamp profiling
WITH date_values AS (
  SELECT 'BRANCHES' entity, 'OpenDate' field,
         CAST(OpenDate AS STRING) raw_value,
         SAFE_CAST(SUBSTR(NULLIF(TRIM(CAST(OpenDate AS STRING)), ''), 1, 10) AS DATE) IS NOT NULL AS is_valid
  FROM `vd-learns-hackathon.bronze_vd_learns.branches`

  UNION ALL
  SELECT 'EMPLOYEES', 'HireDate', CAST(HireDate AS STRING),
         SAFE_CAST(SUBSTR(NULLIF(TRIM(CAST(HireDate AS STRING)), ''), 1, 10) AS DATE) IS NOT NULL
  FROM `vd-learns-hackathon.bronze_vd_learns.employees`

  UNION ALL
  SELECT 'CUSTOMERS', 'DateOfBirth', CAST(DateOfBirth AS STRING),
         SAFE_CAST(SUBSTR(NULLIF(TRIM(CAST(DateOfBirth AS STRING)), ''), 1, 10) AS DATE) IS NOT NULL
  FROM `vd-learns-hackathon.bronze_vd_learns.customers`

  UNION ALL
  SELECT 'CUSTOMERS', 'CreatedDate', CAST(CreatedDate AS STRING),
         SAFE_CAST(SUBSTR(NULLIF(TRIM(CAST(CreatedDate AS STRING)), ''), 1, 10) AS DATE) IS NOT NULL
  FROM `vd-learns-hackathon.bronze_vd_learns.customers`

  UNION ALL
  SELECT 'ACCOUNTS', 'OpenDate', CAST(OpenDate AS STRING),
         SAFE_CAST(SUBSTR(NULLIF(TRIM(CAST(OpenDate AS STRING)), ''), 1, 10) AS DATE) IS NOT NULL
  FROM `vd-learns-hackathon.bronze_vd_learns.accounts`

  UNION ALL
  SELECT 'ACCOUNTS', 'CloseDate', CAST(CloseDate AS STRING),
         SAFE_CAST(SUBSTR(NULLIF(TRIM(CAST(CloseDate AS STRING)), ''), 1, 10) AS DATE) IS NOT NULL
  FROM `vd-learns-hackathon.bronze_vd_learns.accounts`

  UNION ALL
  SELECT 'CARDS', 'IssueDate', CAST(IssueDate AS STRING),
         SAFE_CAST(SUBSTR(NULLIF(TRIM(CAST(IssueDate AS STRING)), ''), 1, 10) AS DATE) IS NOT NULL
  FROM `vd-learns-hackathon.bronze_vd_learns.cards`

  UNION ALL
  SELECT 'CARDS', 'ExpiryDate', CAST(ExpiryDate AS STRING),
         SAFE_CAST(SUBSTR(NULLIF(TRIM(CAST(ExpiryDate AS STRING)), ''), 1, 10) AS DATE) IS NOT NULL
  FROM `vd-learns-hackathon.bronze_vd_learns.cards`

  UNION ALL
  SELECT 'TRANSACTIONS', 'TransactionDateTime',
         CAST(TransactionDateTime AS STRING),
         SAFE_CAST(NULLIF(TRIM(CAST(TransactionDateTime AS STRING)), '') AS TIMESTAMP) IS NOT NULL
  FROM `vd-learns-hackathon.bronze_vd_learns.transactions`

  UNION ALL
  SELECT 'LOANS', 'StartDate', CAST(StartDate AS STRING),
         SAFE_CAST(SUBSTR(NULLIF(TRIM(CAST(StartDate AS STRING)), ''), 1, 10) AS DATE) IS NOT NULL
  FROM `vd-learns-hackathon.bronze_vd_learns.loans`

  UNION ALL
  SELECT 'LOANPAYMENTS', 'DueDate', CAST(DueDate AS STRING),
         SAFE_CAST(SUBSTR(NULLIF(TRIM(CAST(DueDate AS STRING)), ''), 1, 10) AS DATE) IS NOT NULL
  FROM `vd-learns-hackathon.bronze_vd_learns.loanpayments`

  UNION ALL
  SELECT 'LOANPAYMENTS', 'PaymentDate', CAST(PaymentDate AS STRING),
         SAFE_CAST(SUBSTR(NULLIF(TRIM(CAST(PaymentDate AS STRING)), ''), 1, 10) AS DATE) IS NOT NULL
  FROM `vd-learns-hackathon.bronze_vd_learns.loanpayments`
)
SELECT
  entity,
  field,
  COUNT(*) AS total_rows,
  COUNTIF(NULLIF(TRIM(raw_value), '') IS NULL) AS blank_or_null,
  COUNTIF(NULLIF(TRIM(raw_value), '') IS NOT NULL AND is_valid) AS valid_values,
  COUNTIF(NULLIF(TRIM(raw_value), '') IS NOT NULL AND NOT is_valid) AS invalid_nonblank,
  STRING_AGG(
    DISTINCT IF(
      NULLIF(TRIM(raw_value), '') IS NOT NULL AND NOT is_valid,
      raw_value,
      NULL
    ),
    ', ' LIMIT 5
  ) AS invalid_examples
FROM date_values
GROUP BY entity, field
ORDER BY entity, field;


-- == Numeric profiling

WITH numeric_values AS (
  SELECT 'ACCOUNTTYPES' entity, 'InterestRate' field,
         CAST(InterestRate AS STRING) raw_value,
         SAFE_CAST(NULLIF(TRIM(CAST(InterestRate AS STRING)), '') AS NUMERIC) IS NOT NULL AS is_valid
  FROM `vd-learns-hackathon.bronze_vd_learns.accounttypes`

  UNION ALL
  SELECT 'ACCOUNTTYPES', 'MinBalance', CAST(MinBalance AS STRING),
         SAFE_CAST(NULLIF(TRIM(CAST(MinBalance AS STRING)), '') AS NUMERIC) IS NOT NULL
  FROM `vd-learns-hackathon.bronze_vd_learns.accounttypes`

  UNION ALL
  SELECT 'ACCOUNTTYPES', 'OverdraftLimit', CAST(OverdraftLimit AS STRING),
         SAFE_CAST(NULLIF(TRIM(CAST(OverdraftLimit AS STRING)), '') AS NUMERIC) IS NOT NULL
  FROM `vd-learns-hackathon.bronze_vd_learns.accounttypes`

  UNION ALL
  SELECT 'ACCOUNTS', 'CurrentBalance', CAST(CurrentBalance AS STRING),
         SAFE_CAST(NULLIF(TRIM(CAST(CurrentBalance AS STRING)), '') AS NUMERIC) IS NOT NULL
  FROM `vd-learns-hackathon.bronze_vd_learns.accounts`

  UNION ALL
  SELECT 'TRANSACTIONS', 'Amount', CAST(Amount AS STRING),
         SAFE_CAST(NULLIF(TRIM(CAST(Amount AS STRING)), '') AS NUMERIC) IS NOT NULL
  FROM `vd-learns-hackathon.bronze_vd_learns.transactions`

  UNION ALL
  SELECT 'TRANSACTIONS', 'BalanceAfter', CAST(BalanceAfter AS STRING),
         SAFE_CAST(NULLIF(TRIM(CAST(BalanceAfter AS STRING)), '') AS NUMERIC) IS NOT NULL
  FROM `vd-learns-hackathon.bronze_vd_learns.transactions`

  UNION ALL
  SELECT 'LOANS', 'PrincipalAmount', CAST(PrincipalAmount AS STRING),
         SAFE_CAST(NULLIF(TRIM(CAST(PrincipalAmount AS STRING)), '') AS NUMERIC) IS NOT NULL
  FROM `vd-learns-hackathon.bronze_vd_learns.loans`

  UNION ALL
  SELECT 'LOANS', 'InterestRate', CAST(InterestRate AS STRING),
         SAFE_CAST(NULLIF(TRIM(CAST(InterestRate AS STRING)), '') AS NUMERIC) IS NOT NULL
  FROM `vd-learns-hackathon.bronze_vd_learns.loans`

  UNION ALL
  SELECT 'LOANS', 'TermMonths', CAST(TermMonths AS STRING),
         SAFE_CAST(NULLIF(TRIM(CAST(TermMonths AS STRING)), '') AS INT64) IS NOT NULL
  FROM `vd-learns-hackathon.bronze_vd_learns.loans`

  UNION ALL
  SELECT 'LOANPAYMENTS', 'AmountDue', CAST(AmountDue AS STRING),
         SAFE_CAST(NULLIF(TRIM(CAST(AmountDue AS STRING)), '') AS NUMERIC) IS NOT NULL
  FROM `vd-learns-hackathon.bronze_vd_learns.loanpayments`

  UNION ALL
  SELECT 'LOANPAYMENTS', 'AmountPaid', CAST(AmountPaid AS STRING),
         SAFE_CAST(NULLIF(TRIM(CAST(AmountPaid AS STRING)), '') AS NUMERIC) IS NOT NULL
  FROM `vd-learns-hackathon.bronze_vd_learns.loanpayments`
)
SELECT
  entity,
  field,
  COUNT(*) AS total_rows,
  COUNTIF(NULLIF(TRIM(raw_value), '') IS NULL) AS blank_or_null,
  COUNTIF(NULLIF(TRIM(raw_value), '') IS NOT NULL AND is_valid) AS valid_values,
  COUNTIF(NULLIF(TRIM(raw_value), '') IS NOT NULL AND NOT is_valid) AS invalid_nonblank,
  STRING_AGG(
    DISTINCT IF(
      NULLIF(TRIM(raw_value), '') IS NOT NULL AND NOT is_valid,
      raw_value,
      NULL
    ),
    ', ' LIMIT 5
  ) AS invalid_examples
FROM numeric_values
GROUP BY entity, field
ORDER BY entity, field;


-- == 
