import argparse
import sys
from pathlib import Path
from typing import Any

from psycopg import sql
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
SAVEPOINT_NAME = "order_record"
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

    try:
        with connection.cursor() as cursor:
            cursor.execute(f"SAVEPOINT {SAVEPOINT_NAME}")

        insert_order(
            connection,
            order,
        )

        insert_order_items(
            connection,
            order,
        )

        with connection.cursor() as cursor:
            cursor.execute(f"RELEASE SAVEPOINT {SAVEPOINT_NAME}")

        return "PROCESSED"

    except ForeignKeyViolation as error:
        with connection.cursor() as cursor:
            cursor.execute(f"ROLLBACK TO SAVEPOINT {SAVEPOINT_NAME}")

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
            cursor.execute(f"RELEASE SAVEPOINT {SAVEPOINT_NAME}")

        return "QUARANTINED"


def sync_order_id_sequence(connection: Any) -> dict[str, Any]:
    """Advance the orders.order_id identity sequence past MAX(orders.order_id).

    Never moves the sequence backwards and leaves an empty table's unused
    sequence untouched.
    """
    with connection.cursor() as cursor:
        cursor.execute(
            """
            SELECT n.nspname, c.relname, pg_get_serial_sequence('orders', 'order_id')
            FROM pg_class c
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE c.oid = pg_get_serial_sequence('orders', 'order_id')::regclass
            """
        )
        seq_row = cursor.fetchone()
        if seq_row is None or seq_row[2] is None:
            raise RuntimeError("Could not resolve sequence for orders.order_id.")

        schema_name, seq_relname, seq_regclass = seq_row[0], seq_row[1], seq_row[2]

        # Serialize concurrent sequence checks without blocking normal reads.
        cursor.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (seq_regclass,))

        cursor.execute("SELECT COALESCE(MAX(order_id), 0) FROM orders")
        max_row = cursor.fetchone()
        max_order_id = int(max_row[0]) if max_row is not None else 0

        cursor.execute(
            sql.SQL("SELECT last_value, is_called FROM {}").format(
                sql.Identifier(schema_name, seq_relname)
            )
        )
        state_row = cursor.fetchone()
        assert state_row is not None
        prev_last_value = int(state_row[0])
        prev_is_called = bool(state_row[1])

        effective_max_issued = (
            prev_last_value if prev_is_called else prev_last_value - 1
        )
        if max_order_id > 0 and effective_max_issued < max_order_id:
            cursor.execute(
                "SELECT setval(%s::regclass, %s, true)",
                (seq_regclass, max_order_id),
            )
            return {
                "sequence_name": seq_regclass,
                "max_order_id": max_order_id,
                "previous_last_value": prev_last_value,
                "previous_is_called": prev_is_called,
                "new_last_value": max_order_id,
                "advanced": True,
            }

        return {
            "sequence_name": seq_regclass,
            "max_order_id": max_order_id,
            "previous_last_value": prev_last_value,
            "previous_is_called": prev_is_called,
            "new_last_value": prev_last_value,
            "advanced": False,
        }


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

        if records_processed > 0:
            seq_result = sync_order_id_sequence(connection)
            if seq_result["advanced"]:
                logger.info(
                    "order_sequence_synced batch_id=%s sequence=%s "
                    "previous_last_value=%s new_last_value=%s max_order_id=%s",
                    batch_id,
                    seq_result["sequence_name"],
                    seq_result["previous_last_value"],
                    seq_result["new_last_value"],
                    seq_result["max_order_id"],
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


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Load order JSON records into PostgreSQL."
    )
    parser.add_argument(
        "--input",
        dest="input_path",
        type=Path,
        default=JSON_FILE_PATH,
        help=f"Path to orders JSON file (default: {JSON_FILE_PATH}).",
    )
    parser.add_argument(
        "--batch-id",
        required=True,
        help="Unique batch identifier recorded in pipeline_batches.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    configure_logging()
    args = build_parser().parse_args(argv)
    batch_id = args.batch_id.strip()
    if not batch_id:
        logger.error("invalid_argument name=batch_id reason=empty")
        return 2
    if not args.input_path.is_file():
        logger.error(
            "invalid_argument name=input path=%s reason=not_found", args.input_path
        )
        return 2
    orders = read_orders_from_json(args.input_path)
    load_orders(orders, batch_id)
    return 0


if __name__ == "__main__":
    sys.exit(main())
