{{ config(materialized='table') }}

-- Exactly one row per valid transaction, joined through its valid account to its customer.
select
    t.transaction_id,
    t.transaction_datetime,
    t.transaction_type_id,
    t.amount,
    t.currency,
    t.channel,
    t.merchant_category,
    t.description,
    t.balance_after,
    t.employee_id,
    a.account_id,
    a.account_number,
    a.sort_code,
    a.status as account_status,
    a.current_balance,
    a.customer_id,
    c.first_name,
    c.last_name,
    c.customer_segment,
    c.kyc_status
from {{ ref('silver_transactions') }} t
inner join {{ ref('silver_accounts') }} a
    on t.account_id = a.account_id
inner join {{ ref('silver_customers') }} c
    on a.customer_id = c.customer_id
