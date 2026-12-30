{{ config(materialized='table') }}

select
    order_date,
    count(distinct order_id) as total_orders,
    sum(quantity) as total_quantity,
    sum(line_total) as total_revenue
from {{ ref('silver_sales') }}
where
    abs((quantity * unit_price * (1 - discount_rate)) - line_total) <= 0.05
group by order_date
order by order_date
