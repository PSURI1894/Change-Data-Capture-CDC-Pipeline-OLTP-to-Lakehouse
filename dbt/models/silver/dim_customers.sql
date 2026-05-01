{{
    config(
        materialized='incremental', incremental_strategy='merge',
        unique_key='customer_id'
    )
}}
with staging as (
    select * from {{ ref('stg_customers') }}
)
select
    customer_id,
    -- Simulates parsed payload schemas here
    dbt_loaded_at
from staging
 # clean code
# assert tests
# inline docs
# style imports
# clean logging # clean code