import argparse
import sys
from pathlib import Path

from psycopg.errors import UniqueViolation

from batch.connection import get_connection
from batch.customer_readers import read_customers_from_csv
from batch.customer_validators import normalize_email, validate_customer
from batch.logging_config import configure_logging, get_logger
from batch.ops_repo import (
    batch_already_completed,
    complete_batch,
    quarantine_record,
    record_batch_failure,
    start_batch,
)

logger = get_logger(__name__)

PIPELINE_NAME = "customer_batch"
CSV_FILE_PATH = (
    Path(__file__).resolve().parent.parent / "data" / "raw" / "customers.csv"
)


def load_valid_customer(connection, customer):
    with connection.cursor() as cursor:
        cursor.execute(
            """
            INSERT INTO customers (
                customer_name,
                email
            )
            VALUES (%s, %s)
            """,
            (
                customer["customer_name"],
                normalize_email(customer.get("email")),
            ),
        )


def process_customer_with_isolation(
    connection,
    customer,
    batch_id,
):
    savepoint_name = "customer_insert"

    with connection.cursor() as cursor:
        cursor.execute(f"SAVEPOINT {savepoint_name}")

    try:
        load_valid_customer(
            connection,
            customer,
        )

        with connection.cursor() as cursor:
            cursor.execute(f"RELEASE SAVEPOINT {savepoint_name}")

        return True

    except UniqueViolation:
        with connection.cursor() as cursor:
            cursor.execute(f"ROLLBACK TO SAVEPOINT {savepoint_name}")

        failure_reason = f"email already exists: {customer['email']}"

        quarantine_record(
            connection,
            PIPELINE_NAME,
            customer,
            failure_reason,
            "DUPLICATE_RECORD",
            batch_id,
        )

        with connection.cursor() as cursor:
            cursor.execute(f"RELEASE SAVEPOINT {savepoint_name}")

        return False


def load_customers(customers, batch_id):
    connection = get_connection()
    records_received = len(customers)
    batch_started = False

    try:
        if batch_already_completed(connection, batch_id, PIPELINE_NAME):
            logger.info("batch_skipped batch_id=%s reason=already_completed", batch_id)
            return

        valid_customers = []
        invalid_customers = []

        for customer in customers:
            validation_result = validate_customer(customer)

            if validation_result["valid"]:
                valid_customers.append(customer)
            else:
                invalid_customers.append(
                    {
                        "record": customer,
                        "errors": validation_result["errors"],
                    }
                )

        logger.info(
            "batch_validated batch_id=%s received=%s valid=%s invalid=%s",
            batch_id,
            records_received,
            len(valid_customers),
            len(invalid_customers),
        )

        with connection:
            start_batch(
                connection,
                batch_id,
                PIPELINE_NAME,
                records_received,
            )
            batch_started = True

            for item in invalid_customers:
                quarantine_record(
                    connection,
                    PIPELINE_NAME,
                    item["record"],
                    "; ".join(item["errors"]),
                    "VALIDATION_ERROR",
                    batch_id,
                )

            records_processed = 0
            database_quarantined = 0

            for customer in valid_customers:
                inserted = process_customer_with_isolation(
                    connection,
                    customer,
                    batch_id,
                )

                if inserted:
                    records_processed += 1
                else:
                    database_quarantined += 1

            records_quarantined = len(invalid_customers) + database_quarantined

            complete_batch(
                connection,
                batch_id,
                records_processed,
                records_quarantined,
                records_skipped=0,
            )

        logger.info(
            "batch_completed batch_id=%s received=%s processed=%s quarantined=%s",
            batch_id,
            records_received,
            records_processed,
            records_quarantined,
        )

    except Exception:
        if batch_started:
            record_batch_failure(connection, batch_id, PIPELINE_NAME, records_received)
        logger.exception("batch_failed batch_id=%s", batch_id)
        raise

    finally:
        connection.close()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Load customer CSV records into PostgreSQL."
    )
    parser.add_argument(
        "--input",
        dest="input_path",
        type=Path,
        default=CSV_FILE_PATH,
        help=f"Path to customer CSV file (default: {CSV_FILE_PATH}).",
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
    customers = read_customers_from_csv(args.input_path)
    load_customers(customers, batch_id)
    return 0


if __name__ == "__main__":
    sys.exit(main())
