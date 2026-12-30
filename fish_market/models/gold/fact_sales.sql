{{ config(materialized='table') }}

select
    s.order_id,
    s.order_date,
    s.order_timestamp,

    -- Foreign keys to dimensions
    d_channel.channel_key,
    d_store.store_key,
    d_fish.fish_key,
    d_cust.customer_sk,
    s.customer_key,

    -- Measures & attributes
    s.quantity,
    s.unit_price,
    s.discount_rate,
    s.line_total,
    s.payment_method
from {{ ref('silver_sales') }} as s
left join {{ ref('dim_channel') }} as d_channel
    on s.sales_channel = d_channel.sales_channel
left join {{ ref('dim_store') }} as d_store
    on s.store = d_store.store
left join {{ ref('dim_fish') }} as d_fish
    on
        s.fish = d_fish.fish
        and s.order_date >= d_fish.valid_from
        and s.order_date <= coalesce(d_fish.valid_to, date '9999-12-31')
left join {{ ref('dim_customer') }} as d_cust
    on
        s.customer_key = d_cust.customer_key
        and s.order_date >= d_cust.valid_from
        and s.order_date <= coalesce(d_cust.valid_to, date '9999-12-31')
