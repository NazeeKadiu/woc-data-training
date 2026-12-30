{{ config(materialized='table') }}

select distinct
    store,
    md5(coalesce(store, 'unknown')) as store_key
from {{ ref('silver_sales') }}
where store is not null
