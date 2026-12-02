-- Part E.1: sales per region per month (Practice 10, section 5).
select
    d.ym                         as sales_month,
    c.region,
    count(*)                     as orders,
    sum(f.quantity)::bigint      as units_sold,
    sum(f.total_amount)          as revenue
from {{ ref('fact_sales') }}   f
join {{ ref('dim_customer') }} c on f.customer_id = c.customer_id
join {{ ref('dim_date') }}     d on f.date_key    = d.date_key
group by d.ym, c.region
order by sales_month, revenue desc, c.region
