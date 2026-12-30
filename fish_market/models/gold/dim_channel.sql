{{ config(materialized='table') }}

select distinct
    sales_channel,
    md5(coalesce(sales_channel, 'unknown')) as channel_key
from {{ ref('silver_sales') }}
where sales_channel is not null
