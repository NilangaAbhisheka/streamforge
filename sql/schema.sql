-- StreamForge operational and pipeline metadata schema (PostgreSQL 17)
--
-- Fresh-database initialization order:
--   1. sql/schema.sql
--   2. warehouse/dim_customer.sql
--   3. warehouse/dim_product.sql
--   4. warehouse/dim_store.sql
--   5. warehouse/dim_date.sql
--   6. warehouse/fact_sales.sql
--   7. sql/seed.sql
--
-- Note: Do not run against an existing populated database; this script is
-- designed for fresh database initialization and does not reconcile drift.

BEGIN;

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

COMMIT;
