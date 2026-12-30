from pathlib import Path

import pytest

MIGRATION_PATH = (
    Path(__file__).resolve().parent.parent.parent
    / "sql"
    / "migrations"
    / "002_analytics_indexes_and_marts.sql"
)


@pytest.mark.unit
def test_p31_migration_defines_required_indexes_and_views() -> None:
    sql_text = MIGRATION_PATH.read_text(encoding="utf-8")

    # Targeted secondary indexes
    assert "idx_orders_status_order_timestamp" in sql_text
    assert "ON orders (status, order_timestamp)" in sql_text
    assert "idx_order_items_order_id" in sql_text
    assert "ON order_items (order_id)" in sql_text
    assert "idx_fact_sales_date_store_product" in sql_text
    assert "ON fact_sales (date_key, store_key, product_key)" in sql_text

    # Ordinary SQL views (no materialized views)
    assert "MATERIALIZED VIEW" not in sql_text.upper()
    assert "CREATE OR REPLACE VIEW mart_daily_store_sales AS" in sql_text
    assert "CREATE OR REPLACE VIEW mart_product_performance AS" in sql_text
    assert "CREATE OR REPLACE VIEW mart_customer_rfm AS" in sql_text

    # Key business rules encoded in SQL
    assert "COUNT(DISTINCT fs.order_id)" in sql_text
    assert "fs.customer_key <> 0" in sql_text
    assert "fs.customer_key = 0" in sql_text
    assert "MAX(dd.full_date) AS as_of_date" in sql_text
    assert "CURRENT_DATE" not in sql_text.upper()
