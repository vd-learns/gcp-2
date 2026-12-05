{{ config(materialized='table') }}

-- One row per source record rejected by a required use-case validation.
-- Duplicate policy: latest ingestion timestamp, then greatest source record number wins.
with customers as (
    select
        'CUSTOMERS' as entity_name,
        cast(CustomerID as string) as business_key,
        _batch_id as batch_id,
        _source_record_number as source_record_number,
        _ingestion_timestamp as ingestion_timestamp,
        case when {{ is_blank('CustomerID') }} then 'MISSING_PRIMARY_KEY' end as rejection_rule
    from {{ source('bronze', 'customers') }}
),
customer_duplicates as (
    select
        'CUSTOMERS' as entity_name,
        cast(CustomerID as string) as business_key,
        _batch_id as batch_id,
        _source_record_number as source_record_number,
        _ingestion_timestamp as ingestion_timestamp,
        'DUPLICATE_BUSINESS_KEY' as rejection_rule
    from (
        select *,
            row_number() over (
                partition by nullif(trim(CustomerID), '')
                order by _ingestion_timestamp desc, _source_record_number desc
            ) as rn
        from {{ source('bronze', 'customers') }}
        where {{ is_blank('CustomerID') }} = false
    )
    where rn > 1
),
accounts_missing as (
    select
        'ACCOUNTS' as entity_name,
        cast(AccountID as string) as business_key,
        _batch_id as batch_id,
        _source_record_number as source_record_number,
        _ingestion_timestamp as ingestion_timestamp,
        case
            when {{ is_blank('AccountID') }} then 'MISSING_PRIMARY_KEY'
            when {{ is_blank('CustomerID') }} then 'MISSING_JOIN_KEY'
        end as rejection_rule
    from {{ source('bronze', 'accounts') }}
    where {{ is_blank('AccountID') }} or {{ is_blank('CustomerID') }}
),
account_duplicates as (
    select
        'ACCOUNTS' as entity_name,
        cast(AccountID as string) as business_key,
        _batch_id as batch_id,
        _source_record_number as source_record_number,
        _ingestion_timestamp as ingestion_timestamp,
        'DUPLICATE_BUSINESS_KEY' as rejection_rule
    from (
        select *,
            row_number() over (
                partition by nullif(trim(AccountID), '')
                order by _ingestion_timestamp desc, _source_record_number desc
            ) as rn
        from {{ source('bronze', 'accounts') }}
        where {{ is_blank('AccountID') }} = false
    )
    where rn > 1
),
accounts_unmatched as (
    select
        'ACCOUNTS' as entity_name,
        cast(a.AccountID as string) as business_key,
        a._batch_id as batch_id,
        a._source_record_number as source_record_number,
        a._ingestion_timestamp as ingestion_timestamp,
        'UNMATCHED_CUSTOMER' as rejection_rule
    from {{ source('bronze', 'accounts') }} a
    left join {{ ref('silver_customers') }} c
      on safe_cast(a.CustomerID as int64) = c.customer_id
    where not {{ is_blank('a.AccountID') }}
      and not {{ is_blank('a.CustomerID') }}
      and c.customer_id is null
),
transactions_missing as (
    select
        'TRANSACTIONS' as entity_name,
        cast(TransactionID as string) as business_key,
        _batch_id as batch_id,
        _source_record_number as source_record_number,
        _ingestion_timestamp as ingestion_timestamp,
        case
            when {{ is_blank('TransactionID') }} then 'MISSING_PRIMARY_KEY'
            when {{ is_blank('AccountID') }} then 'MISSING_JOIN_KEY'
        end as rejection_rule
    from {{ source('bronze', 'transactions') }}
    where {{ is_blank('TransactionID') }} or {{ is_blank('AccountID') }}
),
transaction_duplicates as (
    select
        'TRANSACTIONS' as entity_name,
        cast(TransactionID as string) as business_key,
        _batch_id as batch_id,
        _source_record_number as source_record_number,
        _ingestion_timestamp as ingestion_timestamp,
        'DUPLICATE_BUSINESS_KEY' as rejection_rule
    from (
        select *,
            row_number() over (
                partition by nullif(trim(TransactionID), '')
                order by _ingestion_timestamp desc, _source_record_number desc
            ) as rn
        from {{ source('bronze', 'transactions') }}
        where {{ is_blank('TransactionID') }} = false
    )
    where rn > 1
),
transactions_unmatched as (
    select
        'TRANSACTIONS' as entity_name,
        cast(t.TransactionID as string) as business_key,
        t._batch_id as batch_id,
        t._source_record_number as source_record_number,
        t._ingestion_timestamp as ingestion_timestamp,
        'UNMATCHED_ACCOUNT' as rejection_rule
    from {{ source('bronze', 'transactions') }} t
    left join {{ ref('silver_accounts') }} a
      on safe_cast(t.AccountID as int64) = a.account_id
    where not {{ is_blank('t.TransactionID') }}
      and not {{ is_blank('t.AccountID') }}
      and a.account_id is null
),
all_rejections as (
    select * from customers
    where rejection_rule is not null
    union all select * from customer_duplicates
    union all select * from accounts_missing
    union all select * from account_duplicates
    union all select * from accounts_unmatched
    union all select * from transactions_missing
    union all select * from transaction_duplicates
    union all select * from transactions_unmatched
)
select
    entity_name,
    business_key,
    batch_id,
    source_record_number,
    ingestion_timestamp,
    rejection_rule
from all_rejections
