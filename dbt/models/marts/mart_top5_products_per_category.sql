-- Part E.2: top 5 best-selling products per category (Practice 10, section 6).
-- Ranked by units sold; revenue and product_id break ties so the rank is stable.
with product_sales as (
    select
        p.category,
        p.product_id,
        p.product_name,
        sum(f.quantity)::bigint as units_sold,
        sum(f.total_amount)     as revenue
    from {{ ref('fact_sales') }}  f
    join {{ ref('dim_product') }} p on f.product_id = p.product_id
    group by p.category, p.product_id, p.product_name
)

select
    category,
    row_number() over (
        partition by category
        order by units_sold desc, revenue desc, product_id
    ) as category_rank,
    product_id,
    product_name,
    units_sold,
    revenue
from product_sales
qualify category_rank <= 5
order by category, category_rank
