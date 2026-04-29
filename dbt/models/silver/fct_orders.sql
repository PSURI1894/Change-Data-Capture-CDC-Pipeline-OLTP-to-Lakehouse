{{
    config(
        materialized='table',
        partition_by='order_date'
    )
}}
select
    order_id,
    customer_id,
    order_date,
    order_status,
    total_amount,
    current_timestamp() as gold_created_at
from {{ source('silver_layer', 'orders') }}
 # clean code
# assert tests
# inline docs
# style imports
# clean logging # clean code