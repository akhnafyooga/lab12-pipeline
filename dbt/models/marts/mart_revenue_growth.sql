-- Part E.3: month-over-month revenue growth with LAG() (Practice 10, section 7).
-- Months without sales are filled with 0 so LAG() always compares adjacent months.
with monthly as (
    select
        date_trunc('month', date_key)::date as month_start,
        sum(total_amount)                   as revenue
    from {{ ref('fact_sales') }}
    group by month_start
),

months as (
    select unnest(generate_series(
        min(month_start), max(month_start), interval '1 month'
    ))::date as month_start
    from monthly
),

revenue_series as (
    select m.month_start, coalesce(s.revenue, 0) as revenue
    from months m
    left join monthly s using (month_start)
),

comparison as (
    select
        *,
        lag(revenue) over (order by month_start) as previous_revenue
    from revenue_series
)

select
    strftime(month_start, '%Y-%m') as sales_month,
    revenue,
    previous_revenue,
    round(100.0 * (revenue - previous_revenue) / nullif(previous_revenue, 0), 2) as growth_pct
from comparison
order by month_start
