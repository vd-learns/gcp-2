{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='account_id'
) }}

with source_rows as (
    select
        safe_cast(nullif(trim(AccountID), '') as int64) as account_id,
        safe_cast(nullif(trim(CustomerID), '') as int64) as customer_id,
        safe_cast(nullif(trim(BranchID), '') as int64) as branch_id,
        safe_cast(nullif(trim(AccountTypeID), '') as int64) as account_type_id,
        nullif(trim(SortCode), '') as sort_code,
        nullif(trim(AccountNumber), '') as account_number,
        safe_cast(nullif(trim(OpenDate), '') as date) as open_date,
        safe_cast(nullif(trim(CloseDate), '') as date) as close_date,
        nullif(trim(Status), '') as status,
        safe_cast(nullif(trim(CurrentBalance), '') as numeric) as current_balance,
        nullif(trim(Currency), '') as currency,
        _source_system as source_system,
        _batch_id as batch_id,
        _source_file as source_file,
        _source_file_fingerprint as source_file_fingerprint,
        _source_record_number as source_record_number,
        _ingestion_timestamp as ingestion_timestamp
    from {{ source('bronze', 'accounts') }}
    where {{ is_blank('AccountID') }} = false
      and {{ is_blank('CustomerID') }} = false
),
latest_per_account as (
    select * except(_rn)
    from (
        select *,
            row_number() over (
                partition by account_id
                order by ingestion_timestamp desc, source_record_number desc
            ) as _rn
        from source_rows
        where account_id is not null and customer_id is not null
    )
    where _rn = 1
)
select a.*
from latest_per_account a
inner join {{ ref('silver_customers') }} c
    on a.customer_id = c.customer_id
