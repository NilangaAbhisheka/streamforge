import uuid

import psycopg
import pytest
from psycopg.errors import UniqueViolation

from batch.migrate import apply_migrations
from batch.ops_repo import (
    batch_already_completed,
    complete_batch,
    fail_batch,
    quarantine_record,
    record_batch_failure,
    start_batch,
)


@pytest.mark.integration
def test_batch_lifecycle_start_complete_and_idempotency(
    test_db_connection: psycopg.Connection,
) -> None:
    apply_migrations(test_db_connection)
    batch_id = f"TEST-OPS-OK-{uuid.uuid4().hex[:8]}"

    try:
        assert batch_already_completed(test_db_connection, batch_id, "order_batch") is (
            False
        )
        start_batch(test_db_connection, batch_id, "order_batch", 3)
        test_db_connection.commit()

        assert batch_already_completed(test_db_connection, batch_id, "order_batch") is (
            False
        )

        # Duplicate start_batch must raise UniqueViolation.
        with pytest.raises(UniqueViolation):
            start_batch(test_db_connection, batch_id, "order_batch", 3)
        test_db_connection.rollback()

        assert complete_batch(test_db_connection, batch_id, 2, 1, 0) is True
        test_db_connection.commit()

        assert batch_already_completed(test_db_connection, batch_id, "order_batch") is (
            True
        )
        assert batch_already_completed(
            test_db_connection, batch_id, "customer_batch"
        ) is (False)
        # Already COMPLETED batch must not be overwritten by complete_batch/fail_batch.
        assert complete_batch(test_db_connection, batch_id, 9, 9, 9) is False
        assert fail_batch(test_db_connection, batch_id) is False
        test_db_connection.commit()

        with test_db_connection.cursor() as cursor:
            cursor.execute(
                "SELECT status, records_processed, records_quarantined, "
                "records_skipped FROM pipeline_batches WHERE batch_id = %s",
                (batch_id,),
            )
            assert cursor.fetchone() == ("COMPLETED", 2, 1, 0)
    finally:
        with test_db_connection.cursor() as cursor:
            cursor.execute(
                "DELETE FROM pipeline_batches WHERE batch_id = %s", (batch_id,)
            )
        test_db_connection.commit()


@pytest.mark.integration
def test_failed_batch_persists_after_rollback_and_is_not_completed(
    test_db_connection: psycopg.Connection,
) -> None:
    apply_migrations(test_db_connection)
    batch_id = f"TEST-OPS-FAIL-{uuid.uuid4().hex[:8]}"

    try:
        start_batch(test_db_connection, batch_id, "order_batch", 5)
        test_db_connection.rollback()

        record_batch_failure(test_db_connection, batch_id, "order_batch", 5)

        assert batch_already_completed(test_db_connection, batch_id, "order_batch") is (
            False
        )
        with test_db_connection.cursor() as cursor:
            cursor.execute(
                "SELECT status, records_received, completed_at IS NOT NULL "
                "FROM pipeline_batches WHERE batch_id = %s",
                (batch_id,),
            )
            assert cursor.fetchone() == ("FAILED", 5, True)
    finally:
        with test_db_connection.cursor() as cursor:
            cursor.execute(
                "DELETE FROM pipeline_batches WHERE batch_id = %s", (batch_id,)
            )
        test_db_connection.commit()


@pytest.mark.integration
def test_quarantine_record_conflict_preserves_original_diagnostics(
    test_db_connection: psycopg.Connection,
) -> None:
    apply_migrations(test_db_connection)
    batch_id = f"TEST-OPS-Q-{uuid.uuid4().hex[:8]}"

    try:
        start_batch(test_db_connection, batch_id, "order_batch", 1)
        first = quarantine_record(
            test_db_connection,
            "order_batch",
            {"order_id": 5001},
            "original failure",
            "VALIDATION_ERROR",
            batch_id,
            source_record_id="5001",
        )
        second = quarantine_record(
            test_db_connection,
            "order_batch",
            {"order_id": 5001},
            "duplicate attempt should not overwrite",
            "VALIDATION_ERROR",
            batch_id,
            source_record_id="5001",
        )
        test_db_connection.commit()

        assert first is True
        assert second is False

        with test_db_connection.cursor() as cursor:
            cursor.execute(
                "SELECT failure_reason FROM pipeline_quarantine "
                "WHERE source = 'order_batch' AND batch_id = %s "
                "AND source_record_id = '5001'",
                (batch_id,),
            )
            rows = cursor.fetchall()
            assert rows == [("original failure",)]
    finally:
        with test_db_connection.cursor() as cursor:
            cursor.execute(
                "DELETE FROM pipeline_quarantine WHERE batch_id = %s", (batch_id,)
            )
            cursor.execute(
                "DELETE FROM pipeline_batches WHERE batch_id = %s", (batch_id,)
            )
        test_db_connection.commit()
