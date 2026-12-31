-- Daily revenue. Revenue is defined as the sum of SUCCESSFUL payments, bucketed
-- by the UTC day they were processed. Grain: one row per revenue_date.
select
    cast(processed_at as date) as revenue_date,
    count(*) as successful_payments,
    sum(amount) as revenue
from {{ ref("fct_payments") }}
where payment_status = 'succeeded'
    and processed_at is not null
group by 1
order by 1
