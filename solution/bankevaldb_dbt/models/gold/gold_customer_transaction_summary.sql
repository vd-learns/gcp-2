{{ config(materialized='table') }}

with transaction_summary as (
    select
        customer_id,
        count(*) as transaction_count,
        sum(if(currency = 'GBP', abs(amount), cast(0 as numeric))) as total_gbp_transaction_value
    from {{ ref('gold_customer_account_transactions') }}
    group by customer_id
)
select
    c.customer_id,
    c.first_name,
    c.last_name,
    coalesce(s.transaction_count, 0) as transaction_count,
    coalesce(s.total_gbp_transaction_value, 0) as total_gbp_transaction_value
from {{ ref('silver_customers') }} c
left join transaction_summary s
    on c.customer_id = s.customer_id
