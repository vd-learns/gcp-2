{{ config(materialized='table') }}

select
    transaction_id,
    transaction_datetime,
    customer_id,
    account_id,
    amount,
    currency,
    channel,
    description
from {{ ref('gold_customer_account_transactions') }}
where currency = 'GBP'
  and amount > 100000
