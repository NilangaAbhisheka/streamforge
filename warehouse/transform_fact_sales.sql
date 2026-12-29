-- Set-based transformation from OLTP orders/order_items into fact_sales.
-- Grain: one row per eligible order_item_id.
-- Business rules:
--   - Only orders with status = 'COMPLETED' are eligible.
--   - Completed orders with zero line items produce no fact rows (flagged by DQ checks).
--   - Completed orders whose stored order_total != SUM(quantity * unit_price)
--     are excluded here and quarantined by batch/load_fact_sales.py.
--   - Refunded, cancelled, and other non-COMPLETED statuses are excluded.
--   - Walk-in orders (customer_id IS NULL) map to dim_customer sentinel key 0.
--   - Non-null customer_id, product_id, store_id, and order date must resolve
--     to existing dimension rows (no silent fallback to sentinel 0).
--   - Idempotent: ON CONFLICT (order_item_id) DO NOTHING preserves existing rows.

WITH order_item_totals AS (
    SELECT
        oi.order_id,
        COUNT(*)::INT AS item_count,
        SUM(oi.quantity * oi.unit_price) AS calculated_total
    FROM order_items oi
    GROUP BY oi.order_id
),
eligible_items AS (
    SELECT
        o.order_id,
        oi.order_item_id,
        dp.product_key,
        CASE
            WHEN o.customer_id IS NULL THEN 0
            ELSE dc.customer_key
        END AS customer_key,
        ds.store_key,
        dd.date_key,
        oi.quantity,
        oi.unit_price,
        (oi.quantity * oi.unit_price) AS sales_amount
    FROM orders o
    JOIN order_item_totals oit
        ON oit.order_id = o.order_id
       AND oit.item_count > 0
       AND oit.calculated_total = o.order_total
    JOIN order_items oi
        ON oi.order_id = o.order_id
    JOIN dim_product dp
        ON dp.product_id = oi.product_id
    JOIN dim_store ds
        ON ds.store_id = o.store_id
    JOIN dim_date dd
        ON dd.full_date = o.order_timestamp::DATE
    LEFT JOIN dim_customer dc
        ON o.customer_id IS NOT NULL
       AND dc.customer_id = o.customer_id
    WHERE o.status = 'COMPLETED'
      AND (o.customer_id IS NULL OR dc.customer_key IS NOT NULL)
)
INSERT INTO fact_sales (
    order_id,
    order_item_id,
    product_key,
    customer_key,
    store_key,
    date_key,
    quantity,
    unit_price,
    sales_amount
)
SELECT
    order_id,
    order_item_id,
    product_key,
    customer_key,
    store_key,
    date_key,
    quantity,
    unit_price,
    sales_amount
FROM eligible_items
ORDER BY order_item_id
ON CONFLICT (order_item_id) DO NOTHING;
