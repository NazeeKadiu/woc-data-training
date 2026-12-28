{{ config(materialized='table') }}

with cleaned as (
    select
        customer_key,
        customer_name,
        email,
        phone,
        order_date,
        trim(delivery_address) as delivery_address,
        trim(postcode) as postcode
    from {{ ref('silver_sales') }}
    where
        customer_key is not null
        and delivery_address is not null
        and trim(delivery_address) <> ''
),

address_history as (
    select
        customer_key,
        delivery_address,
        max(postcode) as postcode,
        max(customer_name) as customer_name,
        max(email) as email,
        max(phone) as phone,
        min(order_date) as valid_from
    from cleaned
    group by customer_key, delivery_address
),

scd2 as (
    select
        customer_key,
        customer_name,
        email,
        phone,
        delivery_address,
        postcode,
        valid_from,
        cast(
            lead(valid_from) over (
                partition by customer_key
                order by valid_from
            ) - interval 1 day
            as date
        ) as valid_to,
        md5(concat_ws('|', customer_key, delivery_address, cast(valid_from as varchar))) as customer_sk
    from address_history
)

select
    *,
    valid_to is null as is_current
from scd2
