{{ config(materialized='table') }}

select
    fish_id,
    fish,
    cast(price_gbp as decimal(10, 2)) as price_gbp,
    cast(valid_from as date) as valid_from,
    cast(valid_to as date) as valid_to,
    md5(concat_ws('|', fish_id, valid_from)) as fish_key,
    valid_to is null as is_current
from read_json_auto('../lake/bronze/ingest_date=2026-12-24/run_ts=114844/price_list.json')
