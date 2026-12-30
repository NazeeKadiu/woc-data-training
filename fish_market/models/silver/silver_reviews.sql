{{ config(materialized='table') }}

with raw_reviews as (
    select
        posted_at,
        cast(posted_at as date) as review_date,
        rating,
        trim(review_id) as review_id,
        trim(customer_name) as customer_name,
        trim(customer_ref) as customer_ref,
        trim(fish) as fish,
        trim(title) as title,
        trim(text) as review_text,
        coalesce(likes, 0) as likes,
        photo is not null as has_photo
    from read_json_auto('../data/raw/customer_reviews.jsonl')
    where review_id is not null
),

deduped as (
    select
        *,
        row_number() over (
            partition by review_id
            order by posted_at desc
        ) as rn
    from raw_reviews
)

select
    review_id,
    posted_at,
    review_date,
    customer_name,
    customer_ref,
    fish,
    rating,
    title,
    review_text,
    likes,
    has_photo
from deduped
where rn = 1
