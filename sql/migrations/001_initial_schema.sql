-- 001_initial_schema.sql
-- Baseline StreamForge schema (PostgreSQL 17).
-- Creates all 7 operational/metadata tables and 5 warehouse tables.
-- Matches canonical definitions in sql/schema.sql and warehouse/*.sql.
-- Executed transactionally by batch/migrate.py (no BEGIN/COMMIT here).

-- Operational and pipeline metadata tables

CREATE TABLE customers (
    customer_id INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    customer_name VARCHAR(255) NOT NULL,
    email VARCHAR(255),
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT customers_email_unique UNIQUE (email)
);

CREATE TABLE products (
    product_id INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    product_name VARCHAR(255) NOT NULL,
    product_category VARCHAR(255),
    price NUMERIC(10, 2) NOT NULL CHECK (price >= 0)
);

CREATE TABLE stores (
    store_id INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    store_name VARCHAR(255) NOT NULL,
    store_location VARCHAR(255) NOT NULL
);

CREATE TABLE orders (
    order_id INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    customer_id INT,
    store_id INT NOT NULL,
    order_timestamp TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    status VARCHAR(20) NOT NULL CHECK (
        status IN ('PENDING', 'COMPLETED', 'CANCELLED', 'REFUNDED')
    ),
    order_total NUMERIC(10, 2) NOT NULL CHECK (order_total >= 0),

    CONSTRAINT fk_orders_customer
        FOREIGN KEY (customer_id)
        REFERENCES customers (customer_id),

    CONSTRAINT fk_orders_store
        FOREIGN KEY (store_id)
        REFERENCES stores (store_id)
);

CREATE TABLE order_items (
    order_item_id INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    order_id INT NOT NULL,
    product_id INT NOT NULL,
    quantity INT NOT NULL CHECK (quantity > 0),
    unit_price NUMERIC(10, 2) NOT NULL CHECK (unit_price >= 0),

    CONSTRAINT fk_order_items_order
        FOREIGN KEY (order_id)
        REFERENCES orders (order_id),

    CONSTRAINT fk_order_items_product
        FOREIGN KEY (product_id)
        REFERENCES products (product_id)
);

CREATE TABLE pipeline_batches (
    batch_id VARCHAR(100) PRIMARY KEY,
    pipeline_name VARCHAR(100) NOT NULL,
    started_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    completed_at TIMESTAMPTZ,
    status VARCHAR(20) NOT NULL CHECK (
        status IN ('STARTED', 'COMPLETED', 'FAILED')
    ),
    records_processed INT NOT NULL DEFAULT 0 CHECK (records_processed >= 0),
    records_received INT NOT NULL DEFAULT 0 CHECK (records_received >= 0),
    records_quarantined INT NOT NULL DEFAULT 0 CHECK (records_quarantined >= 0),
    records_skipped INT NOT NULL DEFAULT 0 CHECK (records_skipped >= 0)
);

CREATE TABLE pipeline_quarantine (
    quarantine_id INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source VARCHAR(100) NOT NULL,
    source_record_id VARCHAR(100),
    raw_record JSONB NOT NULL,
    failure_reason TEXT NOT NULL,
    failure_type VARCHAR(50) NOT NULL,
    batch_id VARCHAR(100),
    status VARCHAR(20) NOT NULL DEFAULT 'PENDING' CHECK (
        status IN ('PENDING', 'RESOLVED', 'IGNORED')
    ),
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT pipeline_quarantine_batch_id_fkey
        FOREIGN KEY (batch_id)
        REFERENCES pipeline_batches (batch_id),

    CONSTRAINT pipeline_quarantine_batch_record_unique
        UNIQUE (source, batch_id, source_record_id)
);

-- Warehouse dimension and fact tables

CREATE TABLE dim_customer (
    customer_key INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    customer_id INT UNIQUE,
    customer_name VARCHAR(255) NOT NULL,
    email VARCHAR(255)
);

CREATE TABLE dim_product (
    product_key INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    product_id INT NOT NULL UNIQUE,
    product_name VARCHAR(255) NOT NULL,
    product_category VARCHAR(255),
    price DECIMAL(10,2) NOT NULL CHECK (price >= 0)
);

CREATE TABLE dim_store (
    store_key INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    store_id INT NOT NULL UNIQUE,
    store_name VARCHAR(255) NOT NULL,
    store_location VARCHAR(255) NOT NULL
);

CREATE TABLE dim_date (
    date_key INT PRIMARY KEY,
    full_date DATE NOT NULL UNIQUE,
    day INT NOT NULL,
    day_name VARCHAR(20) NOT NULL,
    month INT NOT NULL,
    month_name VARCHAR(20) NOT NULL,
    year INT NOT NULL,
    quarter INT NOT NULL,
    day_of_week INT NOT NULL,
    week_of_year INT NOT NULL
);

CREATE TABLE fact_sales (
    sales_key INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    order_id INT NOT NULL,
    order_item_id INT NOT NULL,
    product_key INT NOT NULL,
    customer_key INT NOT NULL,
    store_key INT NOT NULL,
    date_key INT NOT NULL,
    quantity INT NOT NULL CHECK (quantity > 0),
    unit_price DECIMAL(10,2) NOT NULL CHECK (unit_price >= 0),
    sales_amount DECIMAL(10,2) NOT NULL CHECK (sales_amount >= 0),

    CONSTRAINT fact_sales_order_item_unique
        UNIQUE (order_item_id),

    CONSTRAINT fact_sales_product_fk
        FOREIGN KEY (product_key)
        REFERENCES dim_product(product_key),

    CONSTRAINT fact_sales_customer_fk
        FOREIGN KEY (customer_key)
        REFERENCES dim_customer(customer_key),

    CONSTRAINT fact_sales_store_fk
        FOREIGN KEY (store_key)
        REFERENCES dim_store(store_key),

    CONSTRAINT fact_sales_date_fk
        FOREIGN KEY (date_key)
        REFERENCES dim_date(date_key),

    CONSTRAINT fact_sales_amount_check
        CHECK (sales_amount = quantity * unit_price)
);
