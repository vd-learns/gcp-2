{{ config(materialized='table') }}

select
    customer_id,
    first_name,
    last_name,
    transaction_count,
    total_gbp_transaction_value,
    row_number() over (
        order by total_gbp_transaction_value desc, customer_id asc
    ) as customer_rank
from {{ ref('gold_customer_transaction_summary') }}
where total_gbp_transaction_value > 0
qualify customer_rank <= 5
