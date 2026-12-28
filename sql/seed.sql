-- StreamForge reference data seed (PostgreSQL 17)
--
-- Run AFTER sql/schema.sql and warehouse/*.sql on a fresh database.
-- Seeds only verified reference data required for reproducible initialization.
-- Historical operational data (customers, orders, order_items, pipeline_batches,
-- pipeline_quarantine, and fact_sales) is intentionally excluded.

BEGIN;

-- Operational product catalog reference records (IDs match data/raw/orders.json)
INSERT INTO products (product_id, product_name, product_category, price)
OVERRIDING SYSTEM VALUE
VALUES
    (1, 'Chocolate Croissant', 'Pastry', 450.00),
    (4, 'Butter Croissant', 'Pastry', 350.00),
    (5, 'Chocolate Cake', 'Cake', 2500.00),
    (6, 'Cappuccino', 'Beverage', 600.00)
ON CONFLICT (product_id) DO NOTHING;

SELECT setval(
    pg_get_serial_sequence('products', 'product_id'),
    COALESCE((SELECT MAX(product_id) FROM products), 1),
    true
);

-- Operational store reference records
INSERT INTO stores (store_id, store_name, store_location)
OVERRIDING SYSTEM VALUE
VALUES
    (1, 'StreamForge Bakery - Colombo', 'Colombo'),
    (2, 'Colombo Central', 'Colombo'),
    (3, 'Kandy City', 'Kandy')
ON CONFLICT (store_id) DO NOTHING;

SELECT setval(
    pg_get_serial_sequence('stores', 'store_id'),
    COALESCE((SELECT MAX(store_id) FROM stores), 1),
    true
);

-- Walk-in / unknown customer sentinel required by batch/load_fact_sales.py
-- (maps customer_id IS NULL to customer_key = 0)
INSERT INTO dim_customer (customer_key, customer_id, customer_name, email)
OVERRIDING SYSTEM VALUE
VALUES
    (0, NULL, 'Unknown/Walk-in Customer', NULL)
ON CONFLICT (customer_key) DO NOTHING;

-- Product dimension seeded from operational product reference records
INSERT INTO dim_product (product_id, product_name, product_category, price)
VALUES
    (1, 'Chocolate Croissant', 'Pastry', 450.00),
    (4, 'Butter Croissant', 'Pastry', 350.00),
    (5, 'Chocolate Cake', 'Cake', 2500.00),
    (6, 'Cappuccino', 'Beverage', 600.00)
ON CONFLICT (product_id) DO NOTHING;

-- Store dimension seeded from operational store reference records
INSERT INTO dim_store (store_id, store_name, store_location)
VALUES
    (1, 'StreamForge Bakery - Colombo', 'Colombo'),
    (2, 'Colombo Central', 'Colombo'),
    (3, 'Kandy City', 'Kandy')
ON CONFLICT (store_id) DO NOTHING;

-- Date dimension matching verified live range (2025-01-01 to 2027-12-31, 1,095 days)
-- and ISO conventions (day_of_week 1=Mon..7=Sun, ISO week_of_year).
INSERT INTO dim_date (
    date_key,
    full_date,
    day,
    day_name,
    month,
    month_name,
    year,
    quarter,
    day_of_week,
    week_of_year
)
SELECT
    TO_CHAR(d, 'YYYYMMDD')::INT AS date_key,
    d::DATE AS full_date,
    EXTRACT(DAY FROM d)::INT AS day,
    TRIM(TO_CHAR(d, 'Day')) AS day_name,
    EXTRACT(MONTH FROM d)::INT AS month,
    TRIM(TO_CHAR(d, 'Month')) AS month_name,
    EXTRACT(YEAR FROM d)::INT AS year,
    EXTRACT(QUARTER FROM d)::INT AS quarter,
    EXTRACT(ISODOW FROM d)::INT AS day_of_week,
    EXTRACT(WEEK FROM d)::INT AS week_of_year
FROM generate_series('2025-01-01'::DATE, '2027-12-31'::DATE, INTERVAL '1 day') AS d
ON CONFLICT (date_key) DO NOTHING;

COMMIT;
