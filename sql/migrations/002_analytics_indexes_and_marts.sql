-- P3-1: Targeted secondary indexes and ordinary-view analytical marts.
--
-- Indexes:
--   1. idx_orders_status_order_timestamp on orders (status, order_timestamp)
--      Supports status filtering (e.g. status = 'COMPLETED') and date-window
--      joins in fact_sales loading and reconciliation queries.
--   2. idx_order_items_order_id on order_items (order_id)
--      Supports fast joins and aggregations of line items per order.
--   3. idx_fact_sales_date_store_product on fact_sales (date_key, store_key, product_key)
--      Supports date-range, store-level, and product-level analytical scans.
--
-- Analytical marts (ordinary SQL views — no duplicated storage or refresh lag):
--   1. mart_daily_store_sales   (grain: one row per date_key, store_key with sales)
--   2. mart_product_performance (grain: one row per product_key in dim_product)
--   3. mart_customer_rfm        (grain: one row per registered customer_key <> 0 with sales)

CREATE INDEX IF NOT EXISTS idx_orders_status_order_timestamp
    ON orders (status, order_timestamp);

CREATE INDEX IF NOT EXISTS idx_order_items_order_id
    ON order_items (order_id);

CREATE INDEX IF NOT EXISTS idx_fact_sales_date_store_product
    ON fact_sales (date_key, store_key, product_key);

CREATE OR REPLACE VIEW mart_daily_store_sales AS
SELECT
    dd.date_key,
    dd.full_date,
    dd.year,
    dd.quarter,
    dd.month,
    dd.month_name,
    dd.day_name,
    dd.week_of_year,
    ds.store_key,
    ds.store_id,
    ds.store_name,
    ds.store_location,
    SUM(fs.sales_amount)::NUMERIC(18, 2) AS completed_revenue,
    COUNT(DISTINCT fs.order_id) AS completed_orders,
    SUM(fs.quantity) AS items_sold,
    COUNT(*) AS fact_rows,
    ROUND(
        SUM(fs.sales_amount)::NUMERIC
        / NULLIF(COUNT(DISTINCT fs.order_id), 0),
        2
    )::NUMERIC(18, 2) AS avg_order_value,
    COALESCE(
        SUM(fs.sales_amount) FILTER (WHERE fs.customer_key <> 0),
        0
    )::NUMERIC(18, 2) AS registered_revenue,
    COALESCE(
        SUM(fs.sales_amount) FILTER (WHERE fs.customer_key = 0),
        0
    )::NUMERIC(18, 2) AS walk_in_revenue,
    COUNT(DISTINCT fs.order_id) FILTER (WHERE fs.customer_key <> 0) AS registered_orders,
    COUNT(DISTINCT fs.order_id) FILTER (WHERE fs.customer_key = 0) AS walk_in_orders
FROM fact_sales fs
JOIN dim_date dd
    ON dd.date_key = fs.date_key
JOIN dim_store ds
    ON ds.store_key = fs.store_key
GROUP BY
    dd.date_key,
    dd.full_date,
    dd.year,
    dd.quarter,
    dd.month,
    dd.month_name,
    dd.day_name,
    dd.week_of_year,
    ds.store_key,
    ds.store_id,
    ds.store_name,
    ds.store_location;

CREATE OR REPLACE VIEW mart_product_performance AS
SELECT
    dp.product_key,
    dp.product_id,
    dp.product_name,
    dp.product_category,
    dp.price AS list_price,
    COALESCE(SUM(fs.quantity), 0) AS units_sold,
    COALESCE(SUM(fs.sales_amount), 0)::NUMERIC(18, 2) AS revenue,
    COUNT(DISTINCT fs.order_id) AS distinct_orders,
    ROUND(
        SUM(fs.sales_amount)::NUMERIC
        / NULLIF(SUM(fs.quantity), 0),
        2
    )::NUMERIC(18, 2) AS avg_selling_price,
    COALESCE(
        SUM(fs.sales_amount) FILTER (WHERE fs.customer_key <> 0),
        0
    )::NUMERIC(18, 2) AS registered_revenue,
    COALESCE(
        SUM(fs.sales_amount) FILTER (WHERE fs.customer_key = 0),
        0
    )::NUMERIC(18, 2) AS walk_in_revenue,
    ROUND(
        100.0 * COALESCE(SUM(fs.sales_amount), 0)::NUMERIC
        / NULLIF(SUM(COALESCE(SUM(fs.sales_amount), 0)::NUMERIC) OVER (), 0),
        2
    )::NUMERIC(7, 2) AS revenue_share_pct
FROM dim_product dp
LEFT JOIN fact_sales fs
    ON fs.product_key = dp.product_key
GROUP BY
    dp.product_key,
    dp.product_id,
    dp.product_name,
    dp.product_category,
    dp.price;

CREATE OR REPLACE VIEW mart_customer_rfm AS
WITH reporting_date AS (
    SELECT MAX(dd.full_date) AS as_of_date
    FROM fact_sales fs
    JOIN dim_date dd
        ON dd.date_key = fs.date_key
)
SELECT
    dc.customer_key,
    dc.customer_id,
    dc.customer_name,
    dc.email,
    rd.as_of_date AS reporting_date,
    MIN(dd.full_date) AS first_purchase_date,
    MAX(dd.full_date) AS last_purchase_date,
    (rd.as_of_date - MAX(dd.full_date))::INT AS recency_days,
    COUNT(DISTINCT fs.order_id) AS frequency,
    SUM(fs.sales_amount)::NUMERIC(18, 2) AS monetary_value,
    SUM(fs.quantity) AS items_purchased,
    (COUNT(DISTINCT fs.order_id) > 1) AS is_repeat_customer,
    ROUND(
        SUM(fs.sales_amount)::NUMERIC
        / NULLIF(COUNT(DISTINCT fs.order_id), 0),
        2
    )::NUMERIC(18, 2) AS avg_order_value
FROM fact_sales fs
JOIN dim_customer dc
    ON dc.customer_key = fs.customer_key
JOIN dim_date dd
    ON dd.date_key = fs.date_key
CROSS JOIN reporting_date rd
WHERE fs.customer_key <> 0
GROUP BY
    dc.customer_key,
    dc.customer_id,
    dc.customer_name,
    dc.email,
    rd.as_of_date;
