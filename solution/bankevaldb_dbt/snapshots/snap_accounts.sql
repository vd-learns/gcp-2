{% snapshot snap_accounts %}

{{
  config(
    target_schema='silver_vd_learns',
    unique_key='AccountID',
    strategy='check',
    check_cols=[
      'CustomerID', 'BranchID', 'AccountTypeID', 'SortCode',
      'AccountNumber', 'OpenDate', 'CloseDate', 'Status',
      'CurrentBalance'
    ]
  )
}}

SELECT *
FROM {{ ref('slv_accounts') }}

{% endsnapshot %}