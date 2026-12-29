import uuid
from datetime import date
from decimal import Decimal
from pathlib import Path

import psycopg
import pytest

from batch.customer_readers import read_customers_from_csv
from batch.generator import write_synthetic_dataset
from batch.load_customers import load_customers
from batch.load_dimensions import load_dimensions, sync_dim_date
from batch.load_fact_sales import load_fact_sales
from batch.load_orders import load_orders
from batch.migrate import apply_migrations
from batch.order_readers import read_orders_from_json
from tests.integration.conftest import SEED_SQL_PATH


def _migrate_and_seed_oltp_only(conn: psycopg.Connection) -> None:
    """Apply migrations and seed only OLTP reference rows (no manual dim_* rows)."""
    apply_migrations(conn)
    with conn.cursor() as cursor:
        cursor.execute(
            """
            INSERT INTO products (product_id, product_name, product_category, price)
            OVERRIDING SYSTEM VALUE
            VALUES
                (1, 'Chocolate Croissant', 'Pastry', 450.00),
                (4, 'Butter Croissant', 'Pastry', 350.00),
                (5, 'Chocolate Cake', 'Cake', 2500.00),
                (6, 'Cappuccino', 'Beverage', 600.00)
            ON CONFLICT (product_id) DO NOTHING;

            INSERT INTO stores (store_id, store_name, store_location)
            OVERRIDING SYSTEM VALUE
            VALUES
                (1, 'StreamForge Bakery - Colombo', 'Colombo'),
                (2, 'Colombo Central', 'Colombo'),
                (3, 'Kandy City', 'Kandy')
            ON CONFLICT (store_id) DO NOTHING;
            """
        )
    conn.commit()


@pytest.mark.integration
def test_dimension_sync_scd1_updates_preserve_keys_and_sentinel(
    test_db_connection: psycopg.Connection,
) -> None:
    apply_migrations(test_db_connection)
    with test_db_connection.cursor() as cursor:
        cursor.execute(SEED_SQL_PATH.read_text(encoding="utf-8"))
    test_db_connection.commit()

    run_id = uuid.uuid4().hex[:8]
    email = f"dim.{run_id}@example.com"
    updated_email = f"dim.updated.{run_id}@example.com"

    customer_id: int | None = None
    product_id = 900000 + (int(run_id[:4], 16) % 50000)
    store_id = 900000 + (int(run_id[4:], 16) % 50000)

    try:
        with test_db_connection.cursor() as cursor:
            cursor.execute(
                "INSERT INTO customers (customer_name, email) "
                "VALUES (%s, %s) RETURNING customer_id",
                (f"Orig {run_id}", email),
            )
            inserted_cust = cursor.fetchone()
            assert inserted_cust is not None
            customer_id = int(inserted_cust[0])

            cursor.execute(
                "INSERT INTO products (product_id, product_name, product_category, "
                "price) OVERRIDING SYSTEM VALUE VALUES (%s, %s, %s, %s)",
                (product_id, f"Prod {run_id}", "Cat A", Decimal("100.00")),
            )
            cursor.execute(
                "INSERT INTO stores (store_id, store_name, store_location) "
                "OVERRIDING SYSTEM VALUE VALUES (%s, %s, %s)",
                (store_id, f"Store {run_id}", "Loc A"),
            )
        test_db_connection.commit()

        # First sync inserts all 3 new rows and preserves sentinel key 0.
        first = {r["dimension"]: r for r in load_dimensions(test_db_connection)}
        assert first["customer"]["inserted"] >= 1
        assert first["product"]["inserted"] >= 1
        assert first["store"]["inserted"] >= 1

        with test_db_connection.cursor() as cursor:
            cursor.execute(
                "SELECT customer_key FROM dim_customer WHERE customer_id = %s",
                (customer_id,),
            )
            ck_row = cursor.fetchone()
            assert ck_row is not None
            orig_ck = ck_row[0]

            cursor.execute(
                "SELECT product_key FROM dim_product WHERE product_id = %s",
                (product_id,),
            )
            pk_row = cursor.fetchone()
            assert pk_row is not None
            orig_pk = pk_row[0]

            cursor.execute(
                "SELECT store_key FROM dim_store WHERE store_id = %s",
                (store_id,),
            )
            sk_row = cursor.fetchone()
            assert sk_row is not None
            orig_sk = sk_row[0]

        # Idempotent re-run produces zero inserts/updates.
        repeat = {r["dimension"]: r for r in load_dimensions(test_db_connection)}
        assert repeat["customer"]["inserted"] == 0
        assert repeat["customer"]["updated"] == 0
        assert repeat["product"]["inserted"] == 0
        assert repeat["product"]["updated"] == 0
        assert repeat["store"]["inserted"] == 0
        assert repeat["store"]["updated"] == 0

        # SCD Type 1 updates change attributes while keeping surrogate keys intact.
        with test_db_connection.cursor() as cursor:
            cursor.execute(
                "UPDATE customers SET customer_name = %s, email = %s "
                "WHERE customer_id = %s",
                (f"Updated {run_id}", updated_email, customer_id),
            )
            cursor.execute(
                "UPDATE products SET product_name = %s, price = %s "
                "WHERE product_id = %s",
                (f"Prod Upd {run_id}", Decimal("150.00"), product_id),
            )
            cursor.execute(
                "UPDATE stores SET store_location = %s WHERE store_id = %s",
                ("Loc B", store_id),
            )
        test_db_connection.commit()

        upd = {r["dimension"]: r for r in load_dimensions(test_db_connection)}
        assert upd["customer"]["updated"] == 1
        assert upd["product"]["updated"] == 1
        assert upd["store"]["updated"] == 1

        with test_db_connection.cursor() as cursor:
            cursor.execute(
                "SELECT customer_key, customer_name, email "
                "FROM dim_customer WHERE customer_id = %s",
                (customer_id,),
            )
            assert cursor.fetchone() == (orig_ck, f"Updated {run_id}", updated_email)

            cursor.execute(
                "SELECT product_key, product_name, price "
                "FROM dim_product WHERE product_id = %s",
                (product_id,),
            )
            assert cursor.fetchone() == (
                orig_pk,
                f"Prod Upd {run_id}",
                Decimal("150.00"),
            )

            cursor.execute(
                "SELECT store_key, store_location FROM dim_store WHERE store_id = %s",
                (store_id,),
            )
            assert cursor.fetchone() == (orig_sk, "Loc B")

            cursor.execute(
                "SELECT customer_key, customer_id, customer_name, email "
                "FROM dim_customer WHERE customer_key = 0"
            )
            assert cursor.fetchone() == (0, None, "Unknown/Walk-in Customer", None)
    finally:
        with test_db_connection.cursor() as cursor:
            if customer_id is not None:
                cursor.execute(
                    "DELETE FROM dim_customer WHERE customer_id = %s", (customer_id,)
                )
                cursor.execute(
                    "DELETE FROM customers WHERE customer_id = %s", (customer_id,)
                )
            cursor.execute(
                "DELETE FROM dim_product WHERE product_id = %s", (product_id,)
            )
            cursor.execute("DELETE FROM products WHERE product_id = %s", (product_id,))
            cursor.execute("DELETE FROM dim_store WHERE store_id = %s", (store_id,))
            cursor.execute("DELETE FROM stores WHERE store_id = %s", (store_id,))
        test_db_connection.commit()


@pytest.mark.integration
def test_dim_date_range_sync_is_idempotent(
    test_db_connection: psycopg.Connection,
) -> None:
    apply_migrations(test_db_connection)
    first = sync_dim_date(
        test_db_connection,
        start_date=date(2030, 1, 1),
        end_date=date(2030, 1, 3),
    )
    test_db_connection.commit()
    second = sync_dim_date(
        test_db_connection,
        start_date=date(2030, 1, 1),
        end_date=date(2030, 1, 3),
    )
    test_db_connection.commit()

    assert first["examined"] == 3
    assert second["inserted"] == 0

    try:
        with test_db_connection.cursor() as cursor:
            cursor.execute(
                "SELECT date_key, full_date, day_name, month_name, year, quarter, "
                "day_of_week, week_of_year FROM dim_date WHERE date_key = 20300101"
            )
            assert cursor.fetchone() == (
                20300101,
                date(2030, 1, 1),
                "Tuesday",
                "January",
                2030,
                1,
                2,
                1,
            )
    finally:
        with test_db_connection.cursor() as cursor:
            cursor.execute(
                "DELETE FROM dim_date WHERE full_date BETWEEN %s AND %s",
                (date(2030, 1, 1), date(2030, 1, 3)),
            )
        test_db_connection.commit()


@pytest.mark.integration
def test_end_to_end_pipeline_without_manual_dimension_inserts(
    test_db_connection: psycopg.Connection,
    tmp_path: Path,
) -> None:
    """End-to-end: generator -> customers -> orders -> dimensions -> fact_sales."""
    _migrate_and_seed_oltp_only(test_db_connection)

    run_id = uuid.uuid4().hex[:8]
    cust_batch_id = f"TEST-E2E-CUST-{run_id}"
    ord_batch_id = f"TEST-E2E-ORD-{run_id}"
    fact_batch_id = f"TEST-E2E-FACT-{run_id}"
    starting_order_id = 950000 + (int(run_id[:4], 16) % 40000)

    cust_path, ord_path = write_synthetic_dataset(
        tmp_path / "e2e",
        customers_count=3,
        orders_count=4,
        seed=11,
        starting_order_id=starting_order_id,
        invalid_rate=0.0,
    )
    customers = read_customers_from_csv(cust_path)
    orders = read_orders_from_json(ord_path)

    tagged_emails: list[str] = []
    tagged_customers = []
    for idx, customer in enumerate(customers, start=1):
        email = f"e2e.{run_id}.{idx}.{customer['email']}"
        tagged_emails.append(email)
        tagged_customers.append(
            {"customer_name": customer["customer_name"], "email": email}
        )

    inserted_customer_ids: list[int] = []
    order_ids = [o["order_id"] for o in orders]

    try:
        load_customers(tagged_customers, cust_batch_id)

        with test_db_connection.cursor() as cursor:
            cursor.execute(
                "SELECT customer_id FROM customers WHERE email = ANY(%s) "
                "ORDER BY customer_id",
                (tagged_emails,),
            )
            inserted_customer_ids = [int(r[0]) for r in cursor.fetchall()]
        assert len(inserted_customer_ids) == 3

        remapped_orders = []
        for idx, order in enumerate(orders):
            copied = dict(order)
            copied["status"] = "COMPLETED"
            if copied["customer_id"] is not None:
                copied["customer_id"] = inserted_customer_ids[idx % 3]
            remapped_orders.append(copied)

        load_orders(remapped_orders, ord_batch_id)

        # Automated sync populates dim_customer (incl. sentinel), dim_product,
        # dim_store, and dim_date from OLTP with zero manual dim_* SQL.
        load_dimensions(test_db_connection)

        load_fact_sales(fact_batch_id)

        with test_db_connection.cursor() as cursor:
            cursor.execute(
                "SELECT COUNT(*) FROM fact_sales WHERE order_id = ANY(%s)",
                (order_ids,),
            )
            fact_row = cursor.fetchone()
            assert fact_row is not None
            expected_items = sum(len(o["items"]) for o in remapped_orders)
            assert fact_row[0] == expected_items

            # Re-running sync creates no duplicates and preserves sentinel key 0.
            resync = {r["dimension"]: r for r in load_dimensions(test_db_connection)}
            assert resync["customer"]["inserted"] == 0
            assert resync["customer"]["updated"] == 0
            assert resync["product"]["inserted"] == 0
            assert resync["store"]["inserted"] == 0
            assert resync["date"]["inserted"] == 0
    finally:
        with test_db_connection.cursor() as cursor:
            cursor.execute(
                "DELETE FROM fact_sales WHERE order_id = ANY(%s)", (order_ids,)
            )
            cursor.execute(
                "DELETE FROM order_items WHERE order_id = ANY(%s)", (order_ids,)
            )
            cursor.execute("DELETE FROM orders WHERE order_id = ANY(%s)", (order_ids,))
            cursor.execute(
                "DELETE FROM pipeline_quarantine WHERE batch_id = ANY(%s)",
                ([cust_batch_id, ord_batch_id, fact_batch_id],),
            )
            cursor.execute(
                "DELETE FROM pipeline_batches WHERE batch_id = ANY(%s)",
                ([cust_batch_id, ord_batch_id, fact_batch_id],),
            )
            if inserted_customer_ids:
                cursor.execute(
                    "DELETE FROM dim_customer WHERE customer_id = ANY(%s)",
                    (inserted_customer_ids,),
                )
                cursor.execute(
                    "DELETE FROM customers WHERE customer_id = ANY(%s)",
                    (inserted_customer_ids,),
                )
        test_db_connection.commit()
