-- Part E.4: customers with the highest total spending (Practice 10, section 8).
with totals as (
    select
        c.customer_id,
        c.customer_name,
        c.region,
        count(*)            as orders,
        sum(f.total_amount) as total_spending
    from {{ ref('fact_sales') }}   f
    join {{ ref('dim_customer') }} c on f.customer_id = c.customer_id
    group by c.customer_id, c.customer_name, c.region
)

select
    dense_rank() over (order by total_spending desc) as spending_rank,
    customer_id,
    customer_name,
    region,
    orders,
    total_spending
from totals
order by spending_rank, customer_id
