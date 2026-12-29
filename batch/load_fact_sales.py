import argparse
import sys
from decimal import Decimal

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

logger = get_logger(__name__)

PIPELINE_NAME = "fact_sales_batch"
SAVEPOINT_NAME = "fact_order_savepoint"


def build_raw_order(
    order,
    formatted_items,
):
    (
        order_id,
        customer_id,
        store_id,
        order_timestamp,
        status,
        order_total,
    ) = order

    return {
        "order_id": order_id,
        "customer_id": customer_id,
        "store_id": store_id,
        "order_timestamp": str(order_timestamp),
        "status": status,
        "order_total": str(order_total),
        "items": formatted_items,
    }


def get_completed_orders(connection):
    with connection.cursor() as cursor:
        cursor.execute(
            """
            SELECT
                o.order_id,
                o.customer_id,
                o.store_id,
                o.order_timestamp,
                o.status,
                o.order_total
            FROM orders o
            WHERE o.status = 'COMPLETED'
            ORDER BY o.order_id
            """
        )

        return cursor.fetchall()


def get_order_items(connection, order_id):
    with connection.cursor() as cursor:
        cursor.execute(
            """
            SELECT
                order_item_id,
                product_id,
                quantity,
                unit_price
            FROM order_items
            WHERE order_id = %s
            ORDER BY order_item_id
            """,
            (order_id,),
        )

        return cursor.fetchall()


def calculate_order_total(items):
    total = Decimal("0.00")

    for item in items:
        total += Decimal(item["quantity"]) * Decimal(str(item["unit_price"]))

    return total


def get_product_key(connection, product_id):
    with connection.cursor() as cursor:
        cursor.execute(
            """
            SELECT product_key
            FROM dim_product
            WHERE product_id = %s
            """,
            (product_id,),
        )

        row = cursor.fetchone()

        if row is None:
            raise ValueError(
                f"Product dimension lookup failed for product_id={product_id}"
            )

        return row[0]


def get_customer_key(connection, customer_id):
    if customer_id is None:
        return 0

    with connection.cursor() as cursor:
        cursor.execute(
            """
            SELECT customer_key
            FROM dim_customer
            WHERE customer_id = %s
            """,
            (customer_id,),
        )

        row = cursor.fetchone()

        if row is None:
            raise ValueError(
                f"Customer dimension lookup failed for customer_id={customer_id}"
            )

        return row[0]


def get_store_key(connection, store_id):
    with connection.cursor() as cursor:
        cursor.execute(
            """
            SELECT store_key
            FROM dim_store
            WHERE store_id = %s
            """,
            (store_id,),
        )

        row = cursor.fetchone()

        if row is None:
            raise ValueError(f"Store dimension lookup failed for store_id={store_id}")

        return row[0]


def get_date_key(connection, order_timestamp):
    order_date = order_timestamp.date()

    with connection.cursor() as cursor:
        cursor.execute(
            """
            SELECT date_key
            FROM dim_date
            WHERE full_date = %s
            """,
            (order_date,),
        )

        row = cursor.fetchone()

        if row is None:
            raise ValueError(f"Date dimension lookup failed for date={order_date}")

        return row[0]


def insert_fact_row(
    connection,
    order_id,
    order_item_id,
    product_key,
    customer_key,
    store_key,
    date_key,
    quantity,
    unit_price,
):
    sales_amount = Decimal(quantity) * Decimal(str(unit_price))

    with connection.cursor() as cursor:
        cursor.execute(
            """
            INSERT INTO fact_sales (
                order_id,
                order_item_id,
                product_key,
                customer_key,
                store_key,
                date_key,
                quantity,
                unit_price,
                sales_amount
            )
            VALUES (
                %s, %s, %s, %s, %s,
                %s, %s, %s, %s
            )
            ON CONFLICT (order_item_id)
            DO NOTHING
            """,
            (
                order_id,
                order_item_id,
                product_key,
                customer_key,
                store_key,
                date_key,
                quantity,
                unit_price,
                sales_amount,
            ),
        )

        return cursor.rowcount == 1


def process_order(
    connection,
    order,
    batch_id,
):
    (
        order_id,
        customer_id,
        store_id,
        order_timestamp,
        status,
        order_total,
    ) = order

    items = get_order_items(
        connection,
        order_id,
    )

    if not items:
        return "SKIPPED"

    formatted_items = []

    for item in items:
        formatted_items.append(
            {
                "order_item_id": item[0],
                "product_id": item[1],
                "quantity": item[2],
                "unit_price": item[3],
            }
        )

    raw_order = build_raw_order(
        order,
        formatted_items,
    )

    calculated_total = calculate_order_total(formatted_items)

    if Decimal(str(order_total)) != calculated_total:
        quarantine_record(
            connection,
            PIPELINE_NAME,
            raw_order,
            (
                f"Order total mismatch: "
                f"stored={order_total}, "
                f"calculated={calculated_total}"
            ),
            "FACT_VALIDATION_ERROR",
            batch_id,
            source_record_id=str(order_id),
        )

        return "QUARANTINED"

    customer_key = get_customer_key(
        connection,
        customer_id,
    )

    store_key = get_store_key(
        connection,
        store_id,
    )

    date_key = get_date_key(
        connection,
        order_timestamp,
    )

    processed_rows = 0
    skipped_rows = 0

    for item in formatted_items:
        product_key = get_product_key(
            connection,
            item["product_id"],
        )

        inserted = insert_fact_row(
            connection,
            order_id,
            item["order_item_id"],
            product_key,
            customer_key,
            store_key,
            date_key,
            item["quantity"],
            item["unit_price"],
        )

        if inserted:
            processed_rows += 1
        else:
            skipped_rows += 1

    if processed_rows == 0:
        return "SKIPPED"

    return "PROCESSED"


def load_fact_sales(batch_id):
    connection = get_connection()
    records_received = 0
    batch_started = False

    try:
        completed_orders = get_completed_orders(connection)

        records_received = len(completed_orders)

        records_processed = 0
        records_quarantined = 0
        records_skipped = 0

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

        for order in completed_orders:
            try:
                with connection.cursor() as cursor:
                    cursor.execute(f"SAVEPOINT {SAVEPOINT_NAME}")

                result = process_order(
                    connection,
                    order,
                    batch_id,
                )

                with connection.cursor() as cursor:
                    cursor.execute(f"RELEASE SAVEPOINT {SAVEPOINT_NAME}")

                if result == "PROCESSED":
                    records_processed += 1

                elif result == "QUARANTINED":
                    records_quarantined += 1

                elif result == "SKIPPED":
                    records_skipped += 1

            except (
                ForeignKeyViolation,
                ValueError,
            ) as error:
                with connection.cursor() as cursor:
                    cursor.execute(f"ROLLBACK TO SAVEPOINT {SAVEPOINT_NAME}")

                order_id = order[0]
                items = get_order_items(
                    connection,
                    order_id,
                )

                formatted_items = []

                for item in items:
                    formatted_items.append(
                        {
                            "order_item_id": item[0],
                            "product_id": item[1],
                            "quantity": item[2],
                            "unit_price": item[3],
                        }
                    )

                quarantine_record(
                    connection,
                    PIPELINE_NAME,
                    build_raw_order(
                        order,
                        formatted_items,
                    ),
                    str(error),
                    "REFERENCE_ERROR",
                    batch_id,
                    source_record_id=str(order_id),
                )

                with connection.cursor() as cursor:
                    cursor.execute(f"RELEASE SAVEPOINT {SAVEPOINT_NAME}")

                records_quarantined += 1

        if (
            records_received
            != records_processed + records_quarantined + records_skipped
        ):
            raise RuntimeError(
                "Fact batch reconciliation failed: "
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


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Load completed OLTP orders into the fact_sales warehouse table."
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
    load_fact_sales(batch_id)
    return 0


if __name__ == "__main__":
    sys.exit(main())
