import uuid
from pathlib import Path

import psycopg
import pytest

from batch.load_customers import load_customers
from batch.load_orders import load_orders
from batch.migrate import apply_migrations
from batch.order_readers import read_orders_from_json
from tests.integration.conftest import REPO_ROOT, SEED_SQL_PATH

ORDERS_JSON_PATH = Path(REPO_ROOT) / "data" / "raw" / "orders.json"


def _ensure_schema_and_seed(conn: psycopg.Connection) -> None:
    apply_migrations(conn)
    seed_sql = SEED_SQL_PATH.read_text(encoding="utf-8")
    with conn.cursor() as cursor:
        cursor.execute(seed_sql)
    conn.commit()


@pytest.mark.integration
def test_load_orders_isolates_invalid_and_bad_fk_orders(
    test_db_connection: psycopg.Connection,
) -> None:
    _ensure_schema_and_seed(test_db_connection)
    batch_id = f"TEST-ORDER-{uuid.uuid4().hex[:8]}"
    test_customer_id = None
    orders = read_orders_from_json(ORDERS_JSON_PATH)

    try:
        with test_db_connection.cursor() as cursor:
            cursor.execute(
                "INSERT INTO customers (customer_name, email) "
                "VALUES (%s, %s) RETURNING customer_id",
                ("Integration Test Customer", f"{batch_id}@example.com"),
            )
            inserted_customer = cursor.fetchone()
            assert inserted_customer is not None
            test_customer_id = inserted_customer[0]
        test_db_connection.commit()

        # Re-point valid customer_id references to the test-owned customer
        test_orders = []
        for order in orders:
            copied = dict(order)
            if copied["customer_id"] is not None:
                copied["customer_id"] = test_customer_id
            test_orders.append(copied)

        load_orders(test_orders, batch_id)

        with test_db_connection.cursor() as cursor:
            cursor.execute(
                "SELECT order_id FROM orders "
                "WHERE order_id IN (1001, 1002, 1003, 1004, 1005) "
                "ORDER BY order_id"
            )
            assert [row[0] for row in cursor.fetchall()] == [1001, 1002, 1003]

            cursor.execute("SELECT COUNT(*) FROM order_items WHERE order_id = 1001")
            assert cursor.fetchone() == (1,)

            cursor.execute("SELECT COUNT(*) FROM order_items WHERE order_id = 1002")
            assert cursor.fetchone() == (1,)

            cursor.execute("SELECT COUNT(*) FROM order_items WHERE order_id = 1003")
            assert cursor.fetchone() == (2,)

            cursor.execute(
                "SELECT source_record_id, failure_type FROM pipeline_quarantine "
                "WHERE source = 'order_batch' AND batch_id = %s "
                "ORDER BY source_record_id",
                (batch_id,),
            )
            assert cursor.fetchall() == [
                ("1004", "VALIDATION_ERROR"),
                ("1005", "REFERENCE_ERROR"),
            ]
    finally:
        with test_db_connection.cursor() as cursor:
            cursor.execute(
                "DELETE FROM order_items WHERE order_id IN (1001, 1002, 1003)"
            )
            cursor.execute("DELETE FROM orders WHERE order_id IN (1001, 1002, 1003)")
            cursor.execute(
                "DELETE FROM pipeline_quarantine WHERE batch_id = %s",
                (batch_id,),
            )
            cursor.execute(
                "DELETE FROM pipeline_batches WHERE batch_id = %s",
                (batch_id,),
            )
            if test_customer_id is not None:
                cursor.execute(
                    "DELETE FROM customers WHERE customer_id = %s",
                    (test_customer_id,),
                )
        test_db_connection.commit()


@pytest.mark.integration
def test_load_customers_isolates_validation_and_duplicate_errors(
    test_db_connection: psycopg.Connection,
) -> None:
    _ensure_schema_and_seed(test_db_connection)
    batch_id = f"TEST-CUST-{uuid.uuid4().hex[:8]}"
    unique_email = f"{batch_id}@example.com"

    customers = [
        {"customer_name": "Valid One", "email": unique_email},
        {"customer_name": "Duplicate One", "email": unique_email},
        {"customer_name": "", "email": f"missing-{batch_id}@example.com"},
        {"customer_name": "Bad Email", "email": "invalid-email"},
    ]

    try:
        load_customers(customers, batch_id)

        with test_db_connection.cursor() as cursor:
            cursor.execute(
                "SELECT records_received, records_processed, records_quarantined "
                "FROM pipeline_batches WHERE batch_id = %s",
                (batch_id,),
            )
            assert cursor.fetchone() == (4, 1, 3)

            cursor.execute(
                "SELECT failure_type, COUNT(*) FROM pipeline_quarantine "
                "WHERE source = 'customer_batch' AND batch_id = %s "
                "GROUP BY failure_type ORDER BY failure_type",
                (batch_id,),
            )
            assert cursor.fetchall() == [
                ("DUPLICATE_RECORD", 1),
                ("VALIDATION_ERROR", 2),
            ]
    finally:
        with test_db_connection.cursor() as cursor:
            cursor.execute(
                "DELETE FROM pipeline_quarantine WHERE batch_id = %s",
                (batch_id,),
            )
            cursor.execute(
                "DELETE FROM pipeline_batches WHERE batch_id = %s",
                (batch_id,),
            )
            cursor.execute(
                "DELETE FROM customers WHERE email = %s",
                (unique_email,),
            )
        test_db_connection.commit()


@pytest.mark.integration
def test_load_customers_normalizes_blank_email_to_null(
    test_db_connection: psycopg.Connection,
) -> None:
    _ensure_schema_and_seed(test_db_connection)
    batch_id = f"TEST-CUST-NULL-{uuid.uuid4().hex[:8]}"
    customer_name = f"No Email {batch_id}"

    try:
        load_customers(
            [
                {"customer_name": customer_name, "email": "   "},
                {"customer_name": f"{customer_name} 2", "email": ""},
            ],
            batch_id,
        )

        with test_db_connection.cursor() as cursor:
            cursor.execute(
                "SELECT customer_name, email FROM customers "
                "WHERE customer_name IN (%s, %s) ORDER BY customer_name",
                (customer_name, f"{customer_name} 2"),
            )
            assert cursor.fetchall() == [
                (customer_name, None),
                (f"{customer_name} 2", None),
            ]
    finally:
        with test_db_connection.cursor() as cursor:
            cursor.execute(
                "DELETE FROM pipeline_quarantine WHERE batch_id = %s",
                (batch_id,),
            )
            cursor.execute(
                "DELETE FROM pipeline_batches WHERE batch_id = %s",
                (batch_id,),
            )
            cursor.execute(
                "DELETE FROM customers WHERE customer_name IN (%s, %s)",
                (customer_name, f"{customer_name} 2"),
            )
        test_db_connection.commit()
