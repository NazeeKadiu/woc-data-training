with silver as (
    select sum(line_total) as total_revenue
    from {{ ref('silver_sales') }}
),

gold as (
    select sum(line_total) as total_revenue
    from {{ ref('fact_sales') }}
)

select
    silver.total_revenue as silver_total,
    gold.total_revenue as gold_total,
    silver.total_revenue - gold.total_revenue as difference
from silver
cross join gold
where abs(silver.total_revenue - gold.total_revenue) > 0.01
