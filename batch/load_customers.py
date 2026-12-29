from pathlib import Path

from psycopg.errors import UniqueViolation
from psycopg.types.json import Jsonb

from batch.connection import get_connection
from batch.customer_readers import read_customers_from_csv
from batch.customer_validators import validate_customer
from batch.logging_config import configure_logging, get_logger

logger = get_logger(__name__)

CSV_FILE_PATH = (
    Path(__file__).resolve().parent.parent / "data" / "raw" / "customers.csv"
)


def batch_already_completed(connection, batch_id):
    with connection.cursor() as cursor:
        cursor.execute(
            """
            SELECT 1
            FROM pipeline_batches
            WHERE batch_id = %s
              AND status = 'COMPLETED'
            """,
            (batch_id,),
        )

        return cursor.fetchone() is not None


def start_batch(connection, batch_id, records_received):
    with connection.cursor() as cursor:
        cursor.execute(
            """
            INSERT INTO pipeline_batches (
                batch_id,
                pipeline_name,
                status,
                records_received
            )
            VALUES (%s, %s, %s, %s)
            """,
            (
                batch_id,
                "customer_batch",
                "STARTED",
                records_received,
            ),
        )


def complete_batch(
    connection,
    batch_id,
    records_processed,
    records_quarantined,
):
    with connection.cursor() as cursor:
        cursor.execute(
            """
            UPDATE pipeline_batches
            SET
                completed_at = CURRENT_TIMESTAMP,
                status = 'COMPLETED',
                records_processed = %s,
                records_quarantined = %s
            WHERE batch_id = %s
            """,
            (
                records_processed,
                records_quarantined,
                batch_id,
            ),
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
                customer["email"],
            ),
        )


def quarantine_record(
    connection,
    record,
    failure_reason,
    failure_type,
    batch_id,
):
    with connection.cursor() as cursor:
        cursor.execute(
            """
            INSERT INTO pipeline_quarantine (
                source,
                source_record_id,
                raw_record,
                failure_reason,
                failure_type,
                batch_id
            )
            VALUES (%s, %s, %s, %s, %s, %s)
            """,
            (
                "customer_batch",
                None,
                Jsonb(record),
                failure_reason,
                failure_type,
                batch_id,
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

    try:
        if batch_already_completed(connection, batch_id):
            logger.info("batch_skipped batch_id=%s reason=already_completed", batch_id)
            return

        records_received = len(customers)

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
                records_received,
            )

            for item in invalid_customers:
                quarantine_record(
                    connection,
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
            )

        logger.info(
            "batch_completed batch_id=%s received=%s processed=%s quarantined=%s",
            batch_id,
            records_received,
            records_processed,
            records_quarantined,
        )

    except Exception:
        logger.exception("batch_failed batch_id=%s", batch_id)
        raise

    finally:
        connection.close()


if __name__ == "__main__":
    configure_logging()
    customers = read_customers_from_csv(CSV_FILE_PATH)

    load_customers(
        customers,
        "BATCH-009",
    )
