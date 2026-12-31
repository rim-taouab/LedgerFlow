-- Email (PII) must never reach the marts. Fails if any mart exposes an
-- email-like column.
select table_name, column_name
from information_schema.columns
where table_name in (
    'dim_customers', 'dim_products', 'fct_orders', 'fct_order_items',
    'fct_payments', 'mart_daily_revenue'
)
and lower(column_name) like '%email%'
