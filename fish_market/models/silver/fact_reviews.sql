{{ config(materialized='table') }}

select
    r.review_id,
    r.posted_at,
    r.review_date,

    -- Foreign keys
    d_fish.fish_key,
    r.customer_ref,

    -- Measures & attributes
    r.customer_name,
    r.fish,
    r.rating,
    r.likes,
    r.has_photo,
    r.title,
    r.review_text
from {{ ref('silver_reviews') }} as r
left join {{ ref('dim_fish') }} as d_fish
    on
        r.fish = d_fish.fish
        and r.review_date >= d_fish.valid_from
        and r.review_date <= coalesce(d_fish.valid_to, date '9999-12-31')
