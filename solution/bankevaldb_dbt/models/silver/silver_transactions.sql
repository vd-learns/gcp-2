{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='transaction_id'
) }}

with source_rows as (
    select
        safe_cast(nullif(trim(TransactionID), '') as int64) as transaction_id,
        safe_cast(nullif(trim(AccountID), '') as int64) as account_id,
        safe_cast(nullif(trim(TransactionTypeID), '') as int64) as transaction_type_id,
        safe_cast(nullif(trim(TransactionDateTime), '') as timestamp) as transaction_datetime,
        safe_cast(nullif(trim(Amount), '') as numeric) as amount,
        nullif(trim(Currency), '') as currency,
        nullif(trim(Channel), '') as channel,
        nullif(trim(MerchantCategory), '') as merchant_category,
        nullif(trim(Description), '') as description,
        safe_cast(nullif(trim(BalanceAfter), '') as numeric) as balance_after,
        safe_cast(nullif(trim(EmployeeID), '') as int64) as employee_id,
        _source_system as source_system,
        _batch_id as batch_id,
        _source_file as source_file,
        _source_file_fingerprint as source_file_fingerprint,
        _source_record_number as source_record_number,
        _ingestion_timestamp as ingestion_timestamp
    from {{ source('bronze', 'transactions') }}
    where {{ is_blank('TransactionID') }} = false
      and {{ is_blank('AccountID') }} = false
),
latest_per_transaction as (
    select * except(_rn)
    from (
        select *,
            row_number() over (
                partition by transaction_id
                order by ingestion_timestamp desc, source_record_number desc
            ) as _rn
        from source_rows
        where transaction_id is not null and account_id is not null
    )
    where _rn = 1
)
select t.*
from latest_per_transaction t
inner join {{ ref('silver_accounts') }} a
    on t.account_id = a.account_id
