import uuid
from pathlib import Path

import psycopg
import pytest

from batch.customer_readers import read_customers_from_csv
from batch.generator import write_synthetic_dataset
from batch.load_customers import load_customers
from batch.load_orders import load_orders
from batch.migrate import apply_migrations
from batch.order_readers import read_orders_from_json
from tests.integration.conftest import SEED_SQL_PATH


@pytest.mark.integration
def test_synthetic_dataset_loads_end_to_end_with_quarantine(
    test_db_connection: psycopg.Connection,
    tmp_path: Path,
) -> None:
    apply_migrations(test_db_connection)
    with test_db_connection.cursor() as cursor:
        cursor.execute(SEED_SQL_PATH.read_text(encoding="utf-8"))
    test_db_connection.commit()

    run_id = uuid.uuid4().hex[:8]
    cust_batch_id = f"TEST-GEN-CUST-{run_id}"
    order_batch_id = f"TEST-GEN-ORD-{run_id}"
    starting_order_id = 700000 + (int(run_id[:4], 16) % 100000)

    cust_path, ord_path = write_synthetic_dataset(
        tmp_path / "synthetic",
        customers_count=6,
        orders_count=8,
        seed=42,
        starting_order_id=starting_order_id,
        invalid_rate=0.25,
    )

    customers = read_customers_from_csv(cust_path)
    orders = read_orders_from_json(ord_path)

    # Tag emails uniquely so repeated runs against a shared test DB stay isolated.
    tagged_emails: list[str] = []
    tagged_customers = []
    for idx, customer in enumerate(customers, start=1):
        email = customer["email"]
        if email and "@" in email:
            email = f"{run_id}.{idx}.{email}"
            tagged_emails.append(email)
        tagged_customers.append(
            {"customer_name": customer["customer_name"], "email": email}
        )

    inserted_customer_ids: list[int] = []
    order_ids = [order["order_id"] for order in orders]

    try:
        load_customers(tagged_customers, cust_batch_id)

        with test_db_connection.cursor() as cursor:
            cursor.execute(
                "SELECT customer_id FROM customers WHERE email = ANY(%s) "
                "ORDER BY customer_id",
                (tagged_emails,),
            )
            inserted_customer_ids = [row[0] for row in cursor.fetchall()]

            cursor.execute(
                "SELECT status, records_received, "
                "records_processed + records_quarantined "
                "FROM pipeline_batches WHERE batch_id = %s",
                (cust_batch_id,),
            )
            assert cursor.fetchone() == ("COMPLETED", 6, 6)

        assert inserted_customer_ids
        remapped_orders = []
        for order in orders:
            copied = dict(order)
            if copied["customer_id"] is not None:
                copied["customer_id"] = inserted_customer_ids[0]
            remapped_orders.append(copied)

        load_orders(remapped_orders, order_batch_id)

        with test_db_connection.cursor() as cursor:
            cursor.execute(
                "SELECT status, records_received, "
                "records_processed + records_quarantined + records_skipped "
                "FROM pipeline_batches WHERE batch_id = %s",
                (order_batch_id,),
            )
            assert cursor.fetchone() == ("COMPLETED", 8, 8)
    finally:
        with test_db_connection.cursor() as cursor:
            cursor.execute(
                "DELETE FROM order_items WHERE order_id = ANY(%s)", (order_ids,)
            )
            cursor.execute("DELETE FROM orders WHERE order_id = ANY(%s)", (order_ids,))
            cursor.execute(
                "DELETE FROM pipeline_quarantine WHERE batch_id = ANY(%s)",
                ([cust_batch_id, order_batch_id],),
            )
            cursor.execute(
                "DELETE FROM pipeline_batches WHERE batch_id = ANY(%s)",
                ([cust_batch_id, order_batch_id],),
            )
            if inserted_customer_ids:
                cursor.execute(
                    "DELETE FROM customers WHERE customer_id = ANY(%s)",
                    (inserted_customer_ids,),
                )
        test_db_connection.commit()
