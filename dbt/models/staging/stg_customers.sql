with source as (
    select * from {{ source('silver_layer', 'customers') }}
)
select
    customer_id,
    json_payload,
    source_ts_ms,
    current_timestamp() as dbt_loaded_at
from source
 # clean code
# assert tests
# inline docs
# style imports
# clean logging