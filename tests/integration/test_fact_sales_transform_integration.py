import uuid
from decimal import Decimal

import psycopg
import pytest

from batch.load_dimensions import load_dimensions
from batch.load_fact_sales import (
    load_fact_sales,
    run_fact_sales_quality_checks,
)
from batch.migrate import apply_migrations


@pytest.mark.integration
def test_set_based_fact_sales_transform_rules_dq_and_idempotency(
    test_db_connection: psycopg.Connection,
) -> None:
    apply_migrations(test_db_connection)
    run_id = uuid.uuid4().hex[:8]
    base_oid = 600000 + (int(run_id[:4], 16) % 30000)
    prod_id = 600000 + (int(run_id[:4], 16) % 30000)
    store_id = 600000 + (int(run_id[4:], 16) % 30000)

    oid_valid_reg = base_oid + 1
    oid_valid_walkin = base_oid + 2
    oid_zero_item = base_oid + 3
    oid_mismatch = base_oid + 4
    oid_refunded = base_oid + 5
    oid_cancelled = base_oid + 6
    all_oids = [
        oid_valid_reg,
        oid_valid_walkin,
        oid_zero_item,
        oid_mismatch,
        oid_refunded,
        oid_cancelled,
    ]

    b1 = f"TEST-FS-1-{run_id}"
    b2 = f"TEST-FS-2-{run_id}"
    customer_id: int | None = None

    try:
        with test_db_connection.cursor() as cursor:
            cursor.execute(
                "INSERT INTO customers (customer_name, email) "
                "VALUES (%s, %s) RETURNING customer_id",
                (f"Fact Cust {run_id}", f"fs.{run_id}@example.com"),
            )
            crow = cursor.fetchone()
            assert crow is not None
            customer_id = int(crow[0])

            cursor.execute(
                "INSERT INTO products (product_id, product_name, product_category, "
                "price) OVERRIDING SYSTEM VALUE VALUES (%s, %s, %s, %s)",
                (prod_id, f"Fact Prod {run_id}", "TestCat", Decimal("200.00")),
            )
            cursor.execute(
                "INSERT INTO stores (store_id, store_name, store_location) "
                "OVERRIDING SYSTEM VALUE VALUES (%s, %s, %s)",
                (store_id, f"Fact Store {run_id}", "TestCity"),
            )

            # 1) Valid registered completed order (2 items)
            cursor.execute(
                "INSERT INTO orders (order_id, customer_id, store_id, order_timestamp, "
                "status, order_total) OVERRIDING SYSTEM VALUE "
                "VALUES (%s, %s, %s, '2026-06-15T10:00:00Z', 'COMPLETED', 600.00)",
                (oid_valid_reg, customer_id, store_id),
            )
            cursor.execute(
                "INSERT INTO order_items (order_id, product_id, quantity, unit_price) "
                "VALUES (%s, %s, 2, 200.00), (%s, %s, 1, 200.00)",
                (oid_valid_reg, prod_id, oid_valid_reg, prod_id),
            )

            # 2) Valid walk-in completed order (customer_id NULL -> sentinel 0)
            cursor.execute(
                "INSERT INTO orders (order_id, customer_id, store_id, order_timestamp, "
                "status, order_total) OVERRIDING SYSTEM VALUE "
                "VALUES (%s, NULL, %s, '2026-06-16T11:00:00Z', 'COMPLETED', 200.00)",
                (oid_valid_walkin, store_id),
            )
            cursor.execute(
                "INSERT INTO order_items (order_id, product_id, quantity, unit_price) "
                "VALUES (%s, %s, 1, 200.00)",
                (oid_valid_walkin, prod_id),
            )

            # 3) Zero-item completed order (flagged by DQ, no fact row)
            cursor.execute(
                "INSERT INTO orders (order_id, customer_id, store_id, order_timestamp, "
                "status, order_total) OVERRIDING SYSTEM VALUE "
                "VALUES (%s, NULL, %s, '2026-06-16T12:00:00Z', 'COMPLETED', 100.00)",
                (oid_zero_item, store_id),
            )

            # 4) Mismatched completed order (quarantined, no fact row)
            cursor.execute(
                "INSERT INTO orders (order_id, customer_id, store_id, order_timestamp, "
                "status, order_total) OVERRIDING SYSTEM VALUE "
                "VALUES (%s, NULL, %s, '2026-06-16T13:00:00Z', 'COMPLETED', 999.00)",
                (oid_mismatch, store_id),
            )
            cursor.execute(
                "INSERT INTO order_items (order_id, product_id, quantity, unit_price) "
                "VALUES (%s, %s, 1, 200.00)",
                (oid_mismatch, prod_id),
            )

            # 5) Refunded order (excluded, surfaced in summary)
            cursor.execute(
                "INSERT INTO orders (order_id, customer_id, store_id, order_timestamp, "
                "status, order_total) OVERRIDING SYSTEM VALUE "
                "VALUES (%s, NULL, %s, '2026-06-16T14:00:00Z', 'REFUNDED', 250.00)",
                (oid_refunded, store_id),
            )
            cursor.execute(
                "INSERT INTO order_items (order_id, product_id, quantity, unit_price) "
                "VALUES (%s, %s, 1, 250.00)",
                (oid_refunded, prod_id),
            )

            # 6) Cancelled order (excluded)
            cursor.execute(
                "INSERT INTO orders (order_id, customer_id, store_id, order_timestamp, "
                "status, order_total) OVERRIDING SYSTEM VALUE "
                "VALUES (%s, NULL, %s, '2026-06-16T15:00:00Z', 'CANCELLED', 150.00)",
                (oid_cancelled, store_id),
            )
        test_db_connection.commit()

        load_dimensions(test_db_connection)

        res1 = load_fact_sales(b1)
        assert res1 is not None
        assert res1["rows_inserted"] == 3
        assert res1["quarantined_orders"] >= 1
        assert res1["zero_item_completed_orders"] >= 1
        assert res1["refunded_orders"] >= 1
        assert res1["cancelled_orders"] >= 1
        assert res1["reconciled"] is True

        # Idempotent second run inserts 0 new fact rows.
        res2 = load_fact_sales(b2)
        assert res2 is not None
        assert res2["rows_inserted"] == 0
        assert res2["reconciled"] is True

        dq = run_fact_sales_quality_checks(test_db_connection)
        assert dq["null_violations"] == 0
        assert dq["duplicate_order_items"] == 0
        assert dq["orphan_fk_rows"] == 0
        assert dq["ineligible_status_rows"] == 0
        assert dq["reconciled"] is True
        assert oid_zero_item in dq["zero_item_order_ids"]

        with test_db_connection.cursor() as cursor:
            cursor.execute(
                "SELECT order_id, customer_key, sales_amount FROM fact_sales "
                "WHERE order_id = ANY(%s) ORDER BY order_item_id",
                (all_oids,),
            )
            rows = cursor.fetchall()
            assert len(rows) == 3
            assert sum(Decimal(str(r[2])) for r in rows) == Decimal("800.00")
            assert any(r[0] == oid_valid_walkin and r[1] == 0 for r in rows)
            assert all(
                r[0] not in {oid_zero_item, oid_mismatch, oid_refunded, oid_cancelled}
                for r in rows
            )

            cursor.execute(
                "SELECT failure_type FROM pipeline_quarantine "
                "WHERE source = 'fact_sales_batch' AND batch_id = %s "
                "AND source_record_id = %s",
                (b1, str(oid_mismatch)),
            )
            assert cursor.fetchone() == ("FACT_VALIDATION_ERROR",)
    finally:
        with test_db_connection.cursor() as cursor:
            cursor.execute(
                "DELETE FROM fact_sales WHERE order_id = ANY(%s)", (all_oids,)
            )
            cursor.execute(
                "DELETE FROM order_items WHERE order_id = ANY(%s)", (all_oids,)
            )
            cursor.execute("DELETE FROM orders WHERE order_id = ANY(%s)", (all_oids,))
            cursor.execute(
                "DELETE FROM pipeline_quarantine WHERE batch_id = ANY(%s)", ([b1, b2],)
            )
            cursor.execute(
                "DELETE FROM pipeline_batches WHERE batch_id = ANY(%s)", ([b1, b2],)
            )
            if customer_id is not None:
                cursor.execute(
                    "DELETE FROM dim_customer WHERE customer_id = %s", (customer_id,)
                )
                cursor.execute(
                    "DELETE FROM customers WHERE customer_id = %s", (customer_id,)
                )
            cursor.execute("DELETE FROM dim_product WHERE product_id = %s", (prod_id,))
            cursor.execute("DELETE FROM products WHERE product_id = %s", (prod_id,))
            cursor.execute("DELETE FROM dim_store WHERE store_id = %s", (store_id,))
            cursor.execute("DELETE FROM stores WHERE store_id = %s", (store_id,))
        test_db_connection.commit()
