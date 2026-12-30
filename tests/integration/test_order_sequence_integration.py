import uuid
from decimal import Decimal
from unittest.mock import MagicMock

import psycopg
import pytest

from batch import load_orders as load_orders_module
from batch.load_dimensions import load_dimensions
from batch.load_fact_sales import load_fact_sales, run_fact_sales_quality_checks
from batch.load_orders import load_orders, sync_order_id_sequence
from batch.migrate import apply_migrations
from tests.integration.conftest import SEED_SQL_PATH


def _ensure_schema_and_seed(conn: psycopg.Connection) -> None:
    apply_migrations(conn)
    seed_sql = SEED_SQL_PATH.read_text(encoding="utf-8")
    with conn.cursor() as cursor:
        cursor.execute(seed_sql)
    conn.commit()


def _create_test_product_and_store(
    conn: psycopg.Connection,
    run_id: str,
) -> tuple[int, int]:
    prod_id = 700000 + (int(run_id[:4], 16) % 20000)
    store_id = 700000 + (int(run_id[4:], 16) % 20000)
    with conn.cursor() as cursor:
        cursor.execute(
            "INSERT INTO products (product_id, product_name, product_category, price) "
            "OVERRIDING SYSTEM VALUE VALUES (%s, %s, %s, %s)",
            (prod_id, f"Seq Prod {run_id}", "TestCat", Decimal("150.00")),
        )
        cursor.execute(
            "INSERT INTO stores (store_id, store_name, store_location) "
            "OVERRIDING SYSTEM VALUE VALUES (%s, %s, %s)",
            (store_id, f"Seq Store {run_id}", "TestCity"),
        )
    conn.commit()
    return prod_id, store_id


def _cleanup_test_entities(
    conn: psycopg.Connection,
    order_ids: list[int],
    batch_ids: list[str],
    prod_id: int | None = None,
    store_id: int | None = None,
    customer_id: int | None = None,
) -> None:
    with conn.cursor() as cursor:
        if order_ids:
            cursor.execute(
                "DELETE FROM fact_sales WHERE order_id = ANY(%s)", (order_ids,)
            )
            cursor.execute(
                "DELETE FROM order_items WHERE order_id = ANY(%s)", (order_ids,)
            )
            cursor.execute("DELETE FROM orders WHERE order_id = ANY(%s)", (order_ids,))
        if batch_ids:
            cursor.execute(
                "DELETE FROM pipeline_quarantine WHERE batch_id = ANY(%s)",
                (batch_ids,),
            )
            cursor.execute(
                "DELETE FROM pipeline_batches WHERE batch_id = ANY(%s)", (batch_ids,)
            )
        if customer_id is not None:
            cursor.execute(
                "DELETE FROM dim_customer WHERE customer_id = %s", (customer_id,)
            )
            cursor.execute(
                "DELETE FROM customers WHERE customer_id = %s", (customer_id,)
            )
        if prod_id is not None:
            cursor.execute("DELETE FROM dim_product WHERE product_id = %s", (prod_id,))
            cursor.execute("DELETE FROM products WHERE product_id = %s", (prod_id,))
        if store_id is not None:
            cursor.execute("DELETE FROM dim_store WHERE store_id = %s", (store_id,))
            cursor.execute("DELETE FROM stores WHERE store_id = %s", (store_id,))
    conn.commit()


@pytest.mark.integration
def test_order_sequence_sync_after_explicit_ids_and_auto_insert(
    test_db_connection: psycopg.Connection,
) -> None:
    _ensure_schema_and_seed(test_db_connection)
    run_id = uuid.uuid4().hex[:8]
    batch_id = f"TEST-SEQ-{run_id}"
    prod_id, store_id = _create_test_product_and_store(test_db_connection, run_id)
    created_order_ids: list[int] = []

    try:
        with test_db_connection.cursor() as cursor:
            cursor.execute("SELECT COALESCE(MAX(order_id), 0) FROM orders")
            row = cursor.fetchone()
            assert row is not None
            current_max = int(row[0])

        high_oid = max(current_max, 500000) + 500
        created_order_ids.append(high_oid)

        orders = [
            {
                "order_id": high_oid,
                "customer_id": None,
                "store_id": store_id,
                "status": "COMPLETED",
                "order_total": Decimal("300.00"),
                "items": [
                    {
                        "product_id": prod_id,
                        "quantity": 2,
                        "unit_price": Decimal("150.00"),
                    }
                ],
            }
        ]
        load_orders(orders, batch_id)

        # Ordinary identity-generated insert must succeed with ID > high_oid.
        with test_db_connection.cursor() as cursor:
            cursor.execute(
                "INSERT INTO orders (customer_id, store_id, status, order_total) "
                "VALUES (NULL, %s, 'COMPLETED', 150.00) RETURNING order_id",
                (store_id,),
            )
            gen_row = cursor.fetchone()
            assert gen_row is not None
            generated_id = int(gen_row[0])
            created_order_ids.append(generated_id)
        test_db_connection.commit()

        assert generated_id > high_oid

        # Repeating the already-completed batch is idempotent.
        load_orders(orders, batch_id)
        with test_db_connection.cursor() as cursor:
            cursor.execute(
                "SELECT COUNT(*) FROM orders WHERE order_id = %s", (high_oid,)
            )
            assert cursor.fetchone() == (1,)
            cursor.execute(
                "SELECT COUNT(*) FROM order_items WHERE order_id = %s", (high_oid,)
            )
            assert cursor.fetchone() == (1,)
    finally:
        _cleanup_test_entities(
            test_db_connection,
            created_order_ids,
            [batch_id],
            prod_id=prod_id,
            store_id=store_id,
        )


@pytest.mark.integration
def test_order_sequence_never_moves_backwards_in_db(
    test_db_connection: psycopg.Connection,
) -> None:
    _ensure_schema_and_seed(test_db_connection)
    with test_db_connection.cursor() as cursor:
        cursor.execute("SELECT COALESCE(MAX(order_id), 0) FROM orders")
        max_row = cursor.fetchone()
        assert max_row is not None
        target_ahead = int(max_row[0]) + 1000
        cursor.execute(
            "SELECT setval(pg_get_serial_sequence('orders', 'order_id')::regclass, "
            "%s, true)",
            (target_ahead,),
        )
    test_db_connection.commit()

    result = sync_order_id_sequence(test_db_connection)
    test_db_connection.commit()

    assert result["advanced"] is False
    assert result["new_last_value"] >= target_ahead


@pytest.mark.integration
def test_order_sequence_rollback_leaves_no_partial_orders(
    test_db_connection: psycopg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _ensure_schema_and_seed(test_db_connection)
    run_id = uuid.uuid4().hex[:8]
    batch_id = f"TEST-SEQ-RB-{run_id}"
    prod_id, store_id = _create_test_product_and_store(test_db_connection, run_id)
    created_order_ids: list[int] = []

    try:
        with test_db_connection.cursor() as cursor:
            cursor.execute("SELECT COALESCE(MAX(order_id), 0) FROM orders")
            row = cursor.fetchone()
            assert row is not None
            high_oid = max(int(row[0]), 550000) + 500

        orders = [
            {
                "order_id": high_oid,
                "customer_id": None,
                "store_id": store_id,
                "status": "COMPLETED",
                "order_total": Decimal("150.00"),
                "items": [
                    {
                        "product_id": prod_id,
                        "quantity": 1,
                        "unit_price": Decimal("150.00"),
                    }
                ],
            }
        ]

        monkeypatch.setattr(
            load_orders_module,
            "complete_batch",
            MagicMock(side_effect=RuntimeError("simulated post-sync failure")),
        )

        with pytest.raises(RuntimeError, match="simulated post-sync failure"):
            load_orders(orders, batch_id)

        with test_db_connection.cursor() as cursor:
            cursor.execute(
                "SELECT status FROM pipeline_batches WHERE batch_id = %s", (batch_id,)
            )
            assert cursor.fetchone() == ("FAILED",)
            cursor.execute(
                "SELECT COUNT(*) FROM orders WHERE order_id = %s", (high_oid,)
            )
            assert cursor.fetchone() == (0,)
            cursor.execute(
                "SELECT COUNT(*) FROM order_items WHERE order_id = %s", (high_oid,)
            )
            assert cursor.fetchone() == (0,)
            # Harmless sequence gap is acceptable; next auto insert must still succeed.
            cursor.execute(
                "INSERT INTO orders (customer_id, store_id, status, order_total) "
                "VALUES (NULL, %s, 'COMPLETED', 150.00) RETURNING order_id",
                (store_id,),
            )
            gen_row = cursor.fetchone()
            assert gen_row is not None
            gen_id = int(gen_row[0])
            created_order_ids.append(gen_id)
        test_db_connection.commit()

        assert gen_id > high_oid
    finally:
        _cleanup_test_entities(
            test_db_connection,
            created_order_ids,
            [batch_id],
            prod_id=prod_id,
            store_id=store_id,
        )


@pytest.mark.integration
def test_zero_item_and_malformed_orders_quarantined_in_mixed_batch(
    test_db_connection: psycopg.Connection,
) -> None:
    _ensure_schema_and_seed(test_db_connection)
    run_id = uuid.uuid4().hex[:8]
    batch_id = f"TEST-ZERO-{run_id}"
    prod_id, store_id = _create_test_product_and_store(test_db_connection, run_id)
    base_oid = 760000 + (int(run_id[:4], 16) % 20000)
    oid_valid = base_oid + 1
    oid_zero = base_oid + 2
    oid_bad_entry = base_oid + 3
    oid_non_list = base_oid + 4
    all_oids = [oid_valid, oid_zero, oid_bad_entry, oid_non_list]

    orders = [
        {
            "order_id": oid_valid,
            "customer_id": None,
            "store_id": store_id,
            "status": "COMPLETED",
            "order_total": Decimal("300.00"),
            "items": [
                {
                    "product_id": prod_id,
                    "quantity": 1,
                    "unit_price": Decimal("150.00"),
                },
                {
                    "product_id": prod_id,
                    "quantity": 1,
                    "unit_price": Decimal("150.00"),
                },
            ],
        },
        {
            "order_id": oid_zero,
            "customer_id": None,
            "store_id": store_id,
            "status": "COMPLETED",
            "order_total": Decimal("100.00"),
            "items": [],
        },
        {
            "order_id": oid_bad_entry,
            "customer_id": None,
            "store_id": store_id,
            "status": "COMPLETED",
            "order_total": Decimal("150.00"),
            "items": ["not-an-object"],
        },
        {
            "order_id": oid_non_list,
            "customer_id": None,
            "store_id": store_id,
            "status": "COMPLETED",
            "order_total": Decimal("150.00"),
            "items": "bad-items",
        },
    ]

    try:
        load_orders(orders, batch_id)

        with test_db_connection.cursor() as cursor:
            cursor.execute(
                "SELECT order_id FROM orders "
                "WHERE order_id = ANY(%s) ORDER BY order_id",
                (all_oids,),
            )
            assert [r[0] for r in cursor.fetchall()] == [oid_valid]

            cursor.execute(
                "SELECT COUNT(*) FROM order_items WHERE order_id = %s", (oid_valid,)
            )
            assert cursor.fetchone() == (2,)
            cursor.execute(
                "SELECT COUNT(*) FROM order_items WHERE order_id = ANY(%s)",
                ([oid_zero, oid_bad_entry, oid_non_list],),
            )
            assert cursor.fetchone() == (0,)

            cursor.execute(
                "SELECT records_received, records_processed, records_quarantined, "
                "records_skipped FROM pipeline_batches WHERE batch_id = %s",
                (batch_id,),
            )
            assert cursor.fetchone() == (4, 1, 3, 0)

            cursor.execute(
                "SELECT source_record_id, failure_type, failure_reason "
                "FROM pipeline_quarantine "
                "WHERE source = 'order_batch' AND batch_id = %s "
                "ORDER BY source_record_id",
                (batch_id,),
            )
            q_rows = cursor.fetchall()
            assert len(q_rows) == 3
            q_map = {r[0]: (r[1], r[2]) for r in q_rows}
            assert q_map[str(oid_zero)][0] == "VALIDATION_ERROR"
            assert "at least one item" in q_map[str(oid_zero)][1]
            assert q_map[str(oid_bad_entry)][0] == "VALIDATION_ERROR"
            assert "must be an object" in q_map[str(oid_bad_entry)][1]
            assert q_map[str(oid_non_list)][0] == "VALIDATION_ERROR"
            assert "must be a list" in q_map[str(oid_non_list)][1]
    finally:
        _cleanup_test_entities(
            test_db_connection,
            all_oids,
            [batch_id],
            prod_id=prod_id,
            store_id=store_id,
        )


@pytest.mark.integration
def test_end_to_end_p23_sequence_and_fact_sales_reconciliation(
    test_db_connection: psycopg.Connection,
) -> None:
    _ensure_schema_and_seed(test_db_connection)
    run_id = uuid.uuid4().hex[:8]
    order_batch_id = f"TEST-E2E-ORD-{run_id}"
    fact_batch_id = f"TEST-E2E-FACT-{run_id}"
    prod_id, store_id = _create_test_product_and_store(test_db_connection, run_id)
    created_order_ids: list[int] = []
    customer_id: int | None = None

    try:
        with test_db_connection.cursor() as cursor:
            cursor.execute(
                "INSERT INTO customers (customer_name, email) "
                "VALUES (%s, %s) RETURNING customer_id",
                (f"E2E Cust {run_id}", f"e2e.{run_id}@example.com"),
            )
            crow = cursor.fetchone()
            assert crow is not None
            customer_id = int(crow[0])
            cursor.execute("SELECT COALESCE(MAX(order_id), 0) FROM orders")
            mrow = cursor.fetchone()
            assert mrow is not None
            explicit_oid = max(int(mrow[0]), 800000) + 100
        test_db_connection.commit()

        created_order_ids.append(explicit_oid)
        load_dimensions(test_db_connection)

        load_orders(
            [
                {
                    "order_id": explicit_oid,
                    "customer_id": customer_id,
                    "store_id": store_id,
                    "status": "COMPLETED",
                    "order_total": Decimal("300.00"),
                    "items": [
                        {
                            "product_id": prod_id,
                            "quantity": 2,
                            "unit_price": Decimal("150.00"),
                        }
                    ],
                }
            ],
            order_batch_id,
        )

        # Normal order inserted using auto-generated identity.
        with test_db_connection.cursor() as cursor:
            cursor.execute(
                "INSERT INTO orders (customer_id, store_id, status, order_total) "
                "VALUES (%s, %s, 'COMPLETED', 150.00) RETURNING order_id",
                (customer_id, store_id),
            )
            gen_row = cursor.fetchone()
            assert gen_row is not None
            auto_oid = int(gen_row[0])
            created_order_ids.append(auto_oid)
            cursor.execute(
                "INSERT INTO order_items (order_id, product_id, quantity, unit_price) "
                "VALUES (%s, %s, 1, 150.00)",
                (auto_oid, prod_id),
            )
        test_db_connection.commit()

        assert auto_oid > explicit_oid

        load_dimensions(test_db_connection)
        fact_res = load_fact_sales(fact_batch_id)
        assert fact_res is not None
        assert fact_res["reconciled"] is True
        assert fact_res["rows_inserted"] >= 2

        dq = run_fact_sales_quality_checks(test_db_connection)
        assert dq["null_violations"] == 0
        assert dq["duplicate_order_items"] == 0
        assert dq["orphan_fk_rows"] == 0
        assert dq["ineligible_status_rows"] == 0
        assert dq["reconciled"] is True

        with test_db_connection.cursor() as cursor:
            cursor.execute(
                "SELECT order_id, sales_amount FROM fact_sales "
                "WHERE order_id = ANY(%s) ORDER BY order_id",
                (created_order_ids,),
            )
            rows = cursor.fetchall()
            assert rows == [
                (explicit_oid, Decimal("300.00")),
                (auto_oid, Decimal("150.00")),
            ]
    finally:
        _cleanup_test_entities(
            test_db_connection,
            created_order_ids,
            [order_batch_id, fact_batch_id],
            prod_id=prod_id,
            store_id=store_id,
            customer_id=customer_id,
        )
