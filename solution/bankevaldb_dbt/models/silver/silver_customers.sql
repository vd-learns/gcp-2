{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='customer_id'
) }}

with source_rows as (
    select
        safe_cast(nullif(trim(CustomerID), '') as int64) as customer_id,
        nullif(trim(FirstName), '') as first_name,
        nullif(trim(LastName), '') as last_name,
        coalesce(
            safe_cast(DateOfBirth as date),
            date(safe_cast(DateOfBirth as timestamp))
        ) as date_of_birth,
        nullif(trim(NationalInsuranceNumber), '') as national_insurance_number,
        nullif(trim(Email), '') as email,
        nullif(trim(Phone), '') as phone,
        nullif(trim(AddressLine1), '') as address_line1,
        nullif(trim(Town), '') as town,
        nullif(trim(County), '') as county,
        nullif(trim(PostCode), '') as post_code,
        nullif(trim(CustomerSegment), '') as customer_segment,
        nullif(trim(KYCStatus), '') as kyc_status,
        coalesce(
            safe_cast(CreatedDate as date),
            date(safe_cast(CreatedDate as timestamp))
        ) as created_date,
        _source_system as source_system,
        _batch_id as batch_id,
        _source_file as source_file,
        _source_file_fingerprint as source_file_fingerprint,
        _source_record_number as source_record_number,
        _ingestion_timestamp as ingestion_timestamp
    from {{ source('bronze', 'customers') }}
    where {{ is_blank('CustomerID') }} = false
),
latest_per_customer as (
    select * except(_rn)
    from (
        select *,
            row_number() over (
                partition by customer_id
                order by ingestion_timestamp desc, source_record_number desc
            ) as _rn
        from source_rows
        where customer_id is not null
    )
    where _rn = 1
)
select * from latest_per_customer
