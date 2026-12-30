import random
import uuid
from decimal import Decimal
from typing import Any

import psycopg
import pytest

from batch.generator import generate_customers
from batch.load_customers import load_customers
from batch.load_dimensions import load_dimensions
from batch.load_fact_sales import load_fact_sales
from batch.load_orders import load_orders
from batch.migrate import apply_migrations
from tests.integration.conftest import SEED_SQL_PATH


def _ensure_schema_and_seed(conn: psycopg.Connection) -> None:
    apply_migrations(conn)
    seed_sql = SEED_SQL_PATH.read_text(encoding="utf-8")
    with conn.cursor() as cursor:
        cursor.execute(seed_sql)
    conn.commit()


@pytest.mark.integration
def test_p31_indexes_and_views_exist_after_migration(
    test_db_connection: psycopg.Connection,
) -> None:
    _ensure_schema_and_seed(test_db_connection)

    with test_db_connection.cursor() as cursor:
        cursor.execute(
            "SELECT version FROM schema_migrations "
            "WHERE version = '002_analytics_indexes_and_marts.sql'"
        )
        assert cursor.fetchone() == ("002_analytics_indexes_and_marts.sql",)

        cursor.execute(
            "SELECT indexname FROM pg_indexes "
            "WHERE schemaname = 'public' AND indexname = ANY(%s) "
            "ORDER BY indexname",
            (
                [
                    "idx_fact_sales_date_store_product",
                    "idx_order_items_order_id",
                    "idx_orders_status_order_timestamp",
                ],
            ),
        )
        assert [r[0] for r in cursor.fetchall()] == [
            "idx_fact_sales_date_store_product",
            "idx_order_items_order_id",
            "idx_orders_status_order_timestamp",
        ]

        cursor.execute(
            "SELECT table_name, table_type FROM information_schema.tables "
            "WHERE table_schema = 'public' AND table_name = ANY(%s) "
            "ORDER BY table_name",
            (
                [
                    "mart_customer_rfm",
                    "mart_daily_store_sales",
                    "mart_product_performance",
                ],
            ),
        )
        assert cursor.fetchall() == [
            ("mart_customer_rfm", "VIEW"),
            ("mart_daily_store_sales", "VIEW"),
            ("mart_product_performance", "VIEW"),
        ]


@pytest.mark.integration
def test_marts_handle_empty_and_walk_in_only_facts(
    test_db_connection: psycopg.Connection,
) -> None:
    _ensure_schema_and_seed(test_db_connection)
    run_id = uuid.uuid4().hex[:8]
    oid_walkin = 900000 + (int(run_id[:4], 16) % 20000)
    prod_id = 900000 + (int(run_id[:4], 16) % 20000)
    store_id = 900000 + (int(run_id[4:], 16) % 20000)
    order_batch = f"TEST-WI-ORD-{run_id}"
    fact_batch = f"TEST-WI-FACT-{run_id}"

    # Verify all three marts are queryable even with zero fact rows for this test.
    with test_db_connection.cursor() as cursor:
        cursor.execute("SELECT COUNT(*) FROM mart_daily_store_sales")
        assert cursor.fetchone() is not None
        cursor.execute("SELECT COUNT(*) FROM mart_product_performance")
        assert cursor.fetchone() is not None
        cursor.execute("SELECT COUNT(*) FROM mart_customer_rfm")
        assert cursor.fetchone() is not None

    try:
        with test_db_connection.cursor() as cursor:
            cursor.execute(
                "INSERT INTO products (product_id, product_name, product_category, "
                "price) OVERRIDING SYSTEM VALUE VALUES (%s, %s, %s, %s)",
                (prod_id, f"WI Prod {run_id}", "WalkInCat", Decimal("120.00")),
            )
            cursor.execute(
                "INSERT INTO stores (store_id, store_name, store_location) "
                "OVERRIDING SYSTEM VALUE VALUES (%s, %s, %s)",
                (store_id, f"WI Store {run_id}", "WalkInCity"),
            )
        test_db_connection.commit()

        load_dimensions(test_db_connection)
        load_orders(
            [
                {
                    "order_id": oid_walkin,
                    "customer_id": None,
                    "store_id": store_id,
                    "status": "COMPLETED",
                    "order_total": Decimal("240.00"),
                    "items": [
                        {
                            "product_id": prod_id,
                            "quantity": 2,
                            "unit_price": Decimal("120.00"),
                        }
                    ],
                }
            ],
            order_batch,
        )
        load_dimensions(test_db_connection)
        load_fact_sales(fact_batch)

        with test_db_connection.cursor() as cursor:
            # Walk-in order appears in daily store mart under walk_in metrics.
            cursor.execute(
                "SELECT completed_revenue, completed_orders, items_sold, "
                "avg_order_value, registered_revenue, walk_in_revenue, "
                "registered_orders, walk_in_orders "
                "FROM mart_daily_store_sales WHERE store_id = %s",
                (store_id,),
            )
            row = cursor.fetchone()
            assert row == (
                Decimal("240.00"),
                1,
                2,
                Decimal("240.00"),
                Decimal("0.00"),
                Decimal("240.00"),
                0,
                1,
            )

            # Walk-in sentinel customer_key = 0 must never appear in mart_customer_rfm.
            cursor.execute(
                "SELECT COUNT(*) FROM mart_customer_rfm WHERE customer_key = 0"
            )
            assert cursor.fetchone() == (0,)
    finally:
        with test_db_connection.cursor() as cursor:
            cursor.execute("DELETE FROM fact_sales WHERE order_id = %s", (oid_walkin,))
            cursor.execute("DELETE FROM order_items WHERE order_id = %s", (oid_walkin,))
            cursor.execute("DELETE FROM orders WHERE order_id = %s", (oid_walkin,))
            cursor.execute(
                "DELETE FROM pipeline_quarantine WHERE batch_id = ANY(%s)",
                ([order_batch, fact_batch],),
            )
            cursor.execute(
                "DELETE FROM pipeline_batches WHERE batch_id = ANY(%s)",
                ([order_batch, fact_batch],),
            )
            cursor.execute("DELETE FROM dim_product WHERE product_id = %s", (prod_id,))
            cursor.execute("DELETE FROM products WHERE product_id = %s", (prod_id,))
            cursor.execute("DELETE FROM dim_store WHERE store_id = %s", (store_id,))
            cursor.execute("DELETE FROM stores WHERE store_id = %s", (store_id,))
        test_db_connection.commit()


@pytest.mark.integration
def test_end_to_end_marts_reconcile_against_fact_sales(
    test_db_connection: psycopg.Connection,
) -> None:
    """Independent source-to-mart reconciliation across a synthetic E2E dataset."""
    _ensure_schema_and_seed(test_db_connection)
    run_id = uuid.uuid4().hex[:8]
    cust_batch = f"TEST-M-CUST-{run_id}"
    ord_batch = f"TEST-M-ORD-{run_id}"
    fact_batch_1 = f"TEST-M-FACT1-{run_id}"
    fact_batch_2 = f"TEST-M-FACT2-{run_id}"

    # Capture existing reference product/store IDs from seed.
    with test_db_connection.cursor() as cursor:
        cursor.execute("SELECT product_id, price FROM products ORDER BY product_id")
        products = [(int(r[0]), Decimal(str(r[1]))) for r in cursor.fetchall()]
        cursor.execute("SELECT store_id FROM stores ORDER BY store_id")
        store_ids = [int(r[0]) for r in cursor.fetchall()]

    customers = generate_customers(
        4,
        rng=random.Random(42),
        invalid_rate=0.0,
    )
    # Give emails unique run suffix so parallel/repeated runs never collide.
    for i, cust in enumerate(customers):
        if cust.get("email"):
            cust["email"] = f"marts.{run_id}.{i}@example.com"

    created_order_ids: list[int] = []
    created_customer_ids: list[int] = []
    try:
        load_customers(customers, cust_batch)
        with test_db_connection.cursor() as cursor:
            cursor.execute(
                "SELECT customer_id FROM customers "
                "WHERE email LIKE %s ORDER BY customer_id",
                (f"marts.{run_id}.%@example.com",),
            )
            created_customer_ids = [int(r[0]) for r in cursor.fetchall()]
        assert len(created_customer_ids) >= 2

        load_dimensions(test_db_connection)

        # Build deterministic orders covering registered repeat, single, and walk-in.
        p0_id, p0_price = products[0]
        p1_id, p1_price = products[1]
        base_oid = 950000 + (int(run_id[:4], 16) % 10000)
        orders: list[dict[str, Any]] = [
            {
                "order_id": base_oid + 1,
                "customer_id": created_customer_ids[0],
                "store_id": store_ids[0],
                "status": "COMPLETED",
                "order_total": p0_price * 2 + p1_price,
                "items": [
                    {"product_id": p0_id, "quantity": 2, "unit_price": p0_price},
                    {"product_id": p1_id, "quantity": 1, "unit_price": p1_price},
                ],
            },
            {
                "order_id": base_oid + 2,
                "customer_id": created_customer_ids[0],
                "store_id": store_ids[1],
                "status": "COMPLETED",
                "order_total": p0_price,
                "items": [
                    {"product_id": p0_id, "quantity": 1, "unit_price": p0_price},
                ],
            },
            {
                "order_id": base_oid + 3,
                "customer_id": created_customer_ids[1],
                "store_id": store_ids[0],
                "status": "COMPLETED",
                "order_total": p1_price * 3,
                "items": [
                    {"product_id": p1_id, "quantity": 3, "unit_price": p1_price},
                ],
            },
            {
                "order_id": base_oid + 4,
                "customer_id": None,
                "store_id": store_ids[0],
                "status": "COMPLETED",
                "order_total": p0_price,
                "items": [
                    {"product_id": p0_id, "quantity": 1, "unit_price": p0_price},
                ],
            },
        ]
        created_order_ids = [int(o["order_id"]) for o in orders]

        load_orders(orders, ord_batch)
        load_dimensions(test_db_connection)
        res1 = load_fact_sales(fact_batch_1)
        assert res1 is not None
        assert res1["reconciled"] is True

        # Idempotent second fact load produces 0 new rows.
        res2 = load_fact_sales(fact_batch_2)
        assert res2 is not None
        assert res2["rows_inserted"] == 0

        with test_db_connection.cursor() as cursor:
            # Independent source-of-truth totals directly from fact_sales.
            cursor.execute(
                """
                SELECT
                    COALESCE(SUM(sales_amount), 0)::NUMERIC(18, 2),
                    COALESCE(SUM(quantity), 0),
                    COALESCE(
                        SUM(sales_amount) FILTER (WHERE customer_key <> 0), 0
                    )::NUMERIC(18, 2),
                    COALESCE(
                        SUM(sales_amount) FILTER (WHERE customer_key = 0), 0
                    )::NUMERIC(18, 2),
                    COUNT(DISTINCT order_id)
                FROM fact_sales
                """
            )
            src = cursor.fetchone()
            assert src is not None
            src_total, src_qty, src_reg, src_wi, src_orders = src

            # 1) Grain uniqueness checks on all three marts.
            cursor.execute(
                "SELECT COUNT(*) FROM ("
                "  SELECT date_key, store_key FROM mart_daily_store_sales "
                "  GROUP BY date_key, store_key HAVING COUNT(*) > 1"
                ") d"
            )
            assert cursor.fetchone() == (0,)
            cursor.execute(
                "SELECT COUNT(*) FROM ("
                "  SELECT product_key FROM mart_product_performance "
                "  GROUP BY product_key HAVING COUNT(*) > 1"
                ") d"
            )
            assert cursor.fetchone() == (0,)
            cursor.execute(
                "SELECT COUNT(*) FROM ("
                "  SELECT customer_key FROM mart_customer_rfm "
                "  GROUP BY customer_key HAVING COUNT(*) > 1"
                ") d"
            )
            assert cursor.fetchone() == (0,)

            # 2) mart_daily_store_sales reconciles exactly to fact_sales.
            cursor.execute(
                """
                SELECT
                    COALESCE(SUM(completed_revenue), 0)::NUMERIC(18, 2),
                    COALESCE(SUM(items_sold), 0),
                    COALESCE(SUM(registered_revenue), 0)::NUMERIC(18, 2),
                    COALESCE(SUM(walk_in_revenue), 0)::NUMERIC(18, 2)
                FROM mart_daily_store_sales
                """
            )
            assert cursor.fetchone() == (src_total, src_qty, src_reg, src_wi)

            # 3) mart_product_performance reconciles exactly to fact_sales.
            cursor.execute(
                """
                SELECT
                    COALESCE(SUM(revenue), 0)::NUMERIC(18, 2),
                    COALESCE(SUM(units_sold), 0),
                    COALESCE(SUM(registered_revenue), 0)::NUMERIC(18, 2),
                    COALESCE(SUM(walk_in_revenue), 0)::NUMERIC(18, 2)
                FROM mart_product_performance
                """
            )
            assert cursor.fetchone() == (src_total, src_qty, src_reg, src_wi)

            # 4) mart_customer_rfm reconciles to registered-customer revenue only.
            cursor.execute(
                """
                SELECT
                    COALESCE(SUM(monetary_value), 0)::NUMERIC(18, 2),
                    COUNT(*) FILTER (WHERE customer_key = 0)
                FROM mart_customer_rfm
                """
            )
            assert cursor.fetchone() == (src_reg, 0)

            # Verify repeat-customer classification uses distinct orders, not items.
            cursor.execute(
                "SELECT frequency, is_repeat_customer "
                "FROM mart_customer_rfm WHERE customer_id = %s",
                (created_customer_ids[0],),
            )
            assert cursor.fetchone() == (2, True)

            cursor.execute(
                "SELECT frequency, is_repeat_customer "
                "FROM mart_customer_rfm WHERE customer_id = %s",
                (created_customer_ids[1],),
            )
            assert cursor.fetchone() == (1, False)

            assert src_orders >= 4
    finally:
        with test_db_connection.cursor() as cursor:
            if created_order_ids:
                cursor.execute(
                    "DELETE FROM fact_sales WHERE order_id = ANY(%s)",
                    (created_order_ids,),
                )
                cursor.execute(
                    "DELETE FROM order_items WHERE order_id = ANY(%s)",
                    (created_order_ids,),
                )
                cursor.execute(
                    "DELETE FROM orders WHERE order_id = ANY(%s)",
                    (created_order_ids,),
                )
            cursor.execute(
                "DELETE FROM pipeline_quarantine WHERE batch_id = ANY(%s)",
                ([cust_batch, ord_batch, fact_batch_1, fact_batch_2],),
            )
            cursor.execute(
                "DELETE FROM pipeline_batches WHERE batch_id = ANY(%s)",
                ([cust_batch, ord_batch, fact_batch_1, fact_batch_2],),
            )
            if created_customer_ids:
                cursor.execute(
                    "DELETE FROM dim_customer WHERE customer_id = ANY(%s)",
                    (created_customer_ids,),
                )
                cursor.execute(
                    "DELETE FROM customers WHERE customer_id = ANY(%s)",
                    (created_customer_ids,),
                )
        test_db_connection.commit()
