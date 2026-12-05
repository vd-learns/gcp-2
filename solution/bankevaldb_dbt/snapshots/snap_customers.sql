{% snapshot snap_customers %}
{{
  config(
    target_schema='silver_vd_learns',
    unique_key='CustomerID',
    strategy='check',
    check_cols=[
      'FirstName', 'LastName', 'DateOfBirth', 'NationalInsuranceNumber',
      'Email', 'Phone', 'AddressLine1', 'Town', 'County', 'PostCode',
      'CustomerSegment', 'KYCStatus', 'CreatedDate'
    ]
  )
}}
SELECT * FROM {{ ref('slv_customers') }}
{% endsnapshot %}
