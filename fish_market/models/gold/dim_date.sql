{{ config(materialized='table') }}

with date_bounds as (
    select
        min(order_date) as min_date,
        max(order_date) as max_date
    from {{ ref('silver_sales') }}
),

date_spine as (
    select cast(unnest(generate_series(min_date, max_date, interval 1 day)) as date) as date_day
    from date_bounds
)

select
    date_day,
    extract(year from date_day) as calendar_year,
    extract(month from date_day) as calendar_month,
    extract(day from date_day) as day_of_month,
    extract(quarter from date_day) as calendar_quarter,
    extract(week from date_day) as week_of_year,
    strftime(date_day, '%A') as day_name,
    strftime(date_day, '%B') as month_name,
    coalesce(extract(dayofweek from date_day) in (0, 6), false) as is_weekend
from date_spine
order by date_day
