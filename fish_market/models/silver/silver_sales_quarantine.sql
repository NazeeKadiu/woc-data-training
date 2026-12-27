{{ config(materialized='table') }}

select
    *,
    case
        when abs((quantity * unit_price * (1 - discount_rate)) - line_total) > 0.05
            then 'line_total_math_mismatch'
        when order_id is null or order_id = ''
            then 'missing_order_id'
        when unit_price <= 0 or unit_price is null
            then 'invalid_unit_price'
    end as quarantine_reason
from {{ ref('silver_sales') }}
where
    abs((quantity * unit_price * (1 - discount_rate)) - line_total) > 0.05
    or order_id is null
    or order_id = ''
    or unit_price <= 0
    or unit_price is null
