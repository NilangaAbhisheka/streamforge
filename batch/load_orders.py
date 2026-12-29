from pathlib import Path

from psycopg.errors import ForeignKeyViolation

from batch.connection import get_connection
from batch.logging_config import configure_logging, get_logger
from batch.ops_repo import (
    batch_already_completed,
    complete_batch,
    quarantine_record,
    record_batch_failure,
    start_batch,
)
from batch.order_readers import read_orders_from_json
from batch.order_validators import validate_order

logger = get_logger(__name__)

PIPELINE_NAME = "order_batch"
JSON_FILE_PATH = Path(__file__).resolve().parent.parent / "data" / "raw" / "orders.json"


def order_already_loaded(connection, order_id):
    with connection.cursor() as cursor:
        cursor.execute(
            """
            SELECT 1
            FROM orders
            WHERE order_id = %s
            """,
            (order_id,),
        )

        return cursor.fetchone() is not None


def insert_order(connection, order):
    with connection.cursor() as cursor:
        cursor.execute(
            """
            INSERT INTO orders (
                order_id,
                customer_id,
                store_id,
                status,
                order_total
            )
            OVERRIDING SYSTEM VALUE
            VALUES (%s, %s, %s, %s, %s)
            """,
            (
                order["order_id"],
                order["customer_id"],
                order["store_id"],
                order["status"],
                order["order_total"],
            ),
        )


def insert_order_items(connection, order):
    with connection.cursor() as cursor:
        for item in order["items"]:
            cursor.execute(
                """
                INSERT INTO order_items (
                    order_id,
                    product_id,
                    quantity,
                    unit_price
                )
                VALUES (%s, %s, %s, %s)
                """,
                (
                    order["order_id"],
                    item["product_id"],
                    item["quantity"],
                    item["unit_price"],
                ),
            )


def process_order(
    connection,
    order,
    batch_id,
):
    validation_result = validate_order(order)

    if not validation_result["valid"]:
        failure_reason = "; ".join(validation_result["errors"])

        quarantine_record(
            connection,
            PIPELINE_NAME,
            order,
            failure_reason,
            "VALIDATION_ERROR",
            batch_id,
            source_record_id=str(order.get("order_id")),
        )

        return "QUARANTINED"

    if order_already_loaded(
        connection,
        order["order_id"],
    ):
        return "SKIPPED"

    savepoint_name = f"order_{order['order_id']}_savepoint"

    try:
        with connection.cursor() as cursor:
            cursor.execute(f"SAVEPOINT {savepoint_name}")

        insert_order(
            connection,
            order,
        )

        insert_order_items(
            connection,
            order,
        )

        with connection.cursor() as cursor:
            cursor.execute(f"RELEASE SAVEPOINT {savepoint_name}")

        return "PROCESSED"

    except ForeignKeyViolation as error:
        with connection.cursor() as cursor:
            cursor.execute(f"ROLLBACK TO SAVEPOINT {savepoint_name}")

        quarantine_record(
            connection,
            PIPELINE_NAME,
            order,
            str(error),
            "REFERENCE_ERROR",
            batch_id,
            source_record_id=str(order.get("order_id")),
        )

        with connection.cursor() as cursor:
            cursor.execute(f"RELEASE SAVEPOINT {savepoint_name}")

        return "QUARANTINED"


def load_orders(
    orders,
    batch_id,
):
    connection = get_connection()

    records_received = len(orders)
    records_processed = 0
    records_quarantined = 0
    records_skipped = 0
    batch_started = False

    try:
        if batch_already_completed(
            connection,
            batch_id,
            PIPELINE_NAME,
        ):
            logger.info("batch_skipped batch_id=%s reason=already_completed", batch_id)
            return

        start_batch(
            connection,
            batch_id,
            PIPELINE_NAME,
            records_received,
        )
        batch_started = True

        for order in orders:
            result = process_order(
                connection,
                order,
                batch_id,
            )

            if result == "PROCESSED":
                records_processed += 1

            elif result == "QUARANTINED":
                records_quarantined += 1

            elif result == "SKIPPED":
                records_skipped += 1

        if (
            records_received
            != records_processed + records_quarantined + records_skipped
        ):
            raise RuntimeError(
                "Batch reconciliation failed: "
                "received does not equal "
                "processed + quarantined + skipped."
            )

        complete_batch(
            connection,
            batch_id,
            records_processed,
            records_quarantined,
            records_skipped,
        )

        connection.commit()

        logger.info(
            "batch_completed batch_id=%s received=%s processed=%s "
            "quarantined=%s skipped=%s",
            batch_id,
            records_received,
            records_processed,
            records_quarantined,
            records_skipped,
        )

    except Exception:
        connection.rollback()
        if batch_started:
            record_batch_failure(connection, batch_id, PIPELINE_NAME, records_received)
        logger.exception("batch_failed batch_id=%s", batch_id)
        raise

    finally:
        connection.close()


if __name__ == "__main__":
    configure_logging()
    orders = read_orders_from_json(JSON_FILE_PATH)

    load_orders(
        orders,
        "ORDER-BATCH-001",
    )
