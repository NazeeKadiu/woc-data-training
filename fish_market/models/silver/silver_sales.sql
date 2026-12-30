{{ config(materialized='table') }}

with raw_sales as (
    select *
    from read_csv_auto('../lake/bronze/ingest_date=2026-12-24/run_ts=114844/fish_market_sales.csv')
)

select distinct
    -- Identifiers & Customer Info
    cast(quantity as integer) as quantity,
    cast(replace(trim("Unit Price"), '£', '') as decimal(10, 2)) as unit_price,
    cast("Line Total" as decimal(10, 2)) as line_total,
    cast(coalesce(
        try_strptime(trim("Order Date"), '%Y-%m-%d %H:%M'),
        try_strptime(trim("Order Date"), '%Y-%m-%d'),
        try_strptime(trim("Order Date"), '%d/%m/%Y'),
        try_strptime(trim("Order Date"), '%d-%m-%Y'),
        try_strptime(trim("Order Date"), '%d %b %Y')
    ) as date) as order_date,
    ingest_date,
    run_ts,

    -- Rule 5: Generate deterministic surrogate key (email -> phone -> customer_name)
    trim("Order ID") as order_id,

    -- Product & Order Line Details
    trim("Customer Name") as customer_name,
    lower(trim(email)) as email,

    -- Rule 1: Clean Unit Price (strip £ and cast to decimal)
    trim(phone) as phone,

    -- Rule 2: Clean Discount ('10%' -> 0.10, NULL -> 0.00)
    nullif(trim("Delivery Address"), '') as delivery_address,

    upper(trim(postcode)) as postcode,

    -- Rule 3a: Keep the full timestamp (so we don't lose time-of-day data)
    md5(
        coalesce(
            nullif(trim(lower(email)), ''),
            nullif(trim(phone), ''),
            nullif(trim(lower(customer_name)), ''),
            'unknown'
        )
    ) as customer_key,

    -- Rule 3b: Also extract a clean DATE for easy daily/monthly reporting
    trim(fish) as fish,

    -- Rule 4: Standardize categorical text columns
    case
        when discount is null or trim(discount) = '' then cast(0.00 as decimal(5, 2))
        else cast(replace(trim(discount), '%', '') as decimal(5, 2)) / 100.0
    end as discount_rate,
    coalesce(
        try_strptime(trim("Order Date"), '%Y-%m-%d %H:%M'),
        try_strptime(trim("Order Date"), '%Y-%m-%d'),
        try_strptime(trim("Order Date"), '%d/%m/%Y'),
        try_strptime(trim("Order Date"), '%d-%m-%Y'),
        try_strptime(trim("Order Date"), '%d %b %Y')
    ) as order_timestamp,
    case
        when lower(trim("Sales Channel")) in ('web', 'website', 'online') then 'web'
        when lower(trim("Sales Channel")) in ('walk-in', 'walk in') then 'walk-in'
        when lower(trim("Sales Channel")) = 'store' then 'store'
        when lower(trim("Sales Channel")) in ('phone', 'phone order', 'telephone') then 'phone'
        else lower(trim("Sales Channel"))
    end as sales_channel,
    trim(store) as store,

    -- Ingestion metadata (lineage)
    lower(trim("Payment Method")) as payment_method,
    nullif(trim(notes), '') as notes

from raw_sales
