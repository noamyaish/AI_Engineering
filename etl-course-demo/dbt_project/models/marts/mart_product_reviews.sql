-- תרגיל כיתה - שלב 3: טבלת mart לכל מוצר
-- ================================================
-- שורה אחת לכל מוצר (כל 8 המוצרים, גם בלי ביקורות!) עם העמודות:
--   product_id, product_name, category,
--   review_count, avg_rating (מעוגל ל-2 ספרות), negative_reviews (דירוג <= 2),
--   paid_orders, revenue (רק הזמנות בסטטוס paid, מתוך fct_orders)
--
-- רמז: שני CTE-ים (ביקורות, מכירות) ו-left join מ-stg_products
-- בדיקה: python exercises/check_exercise.py 3

-- TODO
-- select 1 as todo

with reviews_agg as (
    select
        product_id,
        count(*)                            as review_count,
        round(avg(rating), 2)               as avg_rating,
        count(*) filter (where rating <= 2) as negative_reviews
    from {{ ref('stg_reviews') }}
    group by product_id
),

sales_agg as (
    select
        product_id,
        count(*)    as paid_orders,
        sum(amount) as revenue
    from {{ ref('fct_orders') }}
    where status = 'paid'
    group by product_id
)

select
    p.product_id,
    p.product_name,
    p.category,
    coalesce(r.review_count, 0)     as review_count,
    r.avg_rating,
    coalesce(r.negative_reviews, 0) as negative_reviews,
    coalesce(s.paid_orders, 0)      as paid_orders,
    coalesce(s.revenue, 0)          as revenue
from {{ ref('stg_products') }} p
left join reviews_agg r on p.product_id = r.product_id
left join sales_agg s   on p.product_id = s.product_id
order by p.product_id
