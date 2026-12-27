{{ config(materialized='table') }}

with raw_sales as (
    select *
    from
        read_csv_auto(
            '../lake/bronze/ingest_date=2026-12-24/run_ts=114844/fish_market_sales.csv'
        )
)

select
    *,
    -- Rule 1: Clean Unit Price (strip £ and cast to decimal)
    cast(replace(trim("Unit Price"), '£', '') as decimal(10, 2)) as unit_price,

    -- Rule 2: Clean Discount ('10%' -> 0.10, NULL -> 0.00)
    case
        when
            discount is null or trim(discount) = ''
            then cast(0.00 as decimal(5, 2))
        else cast(replace(trim(discount), '%', '') as decimal(5, 2)) / 100.0
    end as discount_rate
from raw_sales
