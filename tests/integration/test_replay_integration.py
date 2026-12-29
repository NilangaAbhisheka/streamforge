import uuid
from collections.abc import Mapping

import psycopg
import pytest

from batch.migrate import apply_migrations
from batch.ops_repo import (
    list_quarantine_records,
    quarantine_record,
    start_batch,
)
from batch.replay_quarantine import (
    ignore_quarantine_record,
    replay_quarantine_record,
)
from tests.integration.conftest import SEED_SQL_PATH


def _setup(conn: psycopg.Connection) -> None:
    apply_migrations(conn)
    with conn.cursor() as cursor:
        cursor.execute(SEED_SQL_PATH.read_text(encoding="utf-8"))
    conn.commit()


def _insert_quarantine(
    conn: psycopg.Connection,
    batch_id: str,
    source: str,
    raw_record: Mapping[str, object],
    reason: str,
    failure_type: str,
    source_record_id: str | None,
) -> int:
    start_batch(conn, batch_id, source, 1)
    quarantine_record(
        conn,
        source,
        raw_record,
        reason,
        failure_type,
        batch_id,
        source_record_id=source_record_id,
    )
    conn.commit()
    rows = list_quarantine_records(conn, batch_id=batch_id, limit=1)
    assert len(rows) == 1
    return int(rows[0]["quarantine_id"])


@pytest.mark.integration
def test_replay_customer_after_correction_preserves_diagnostics(
    test_db_connection: psycopg.Connection,
) -> None:
    _setup(test_db_connection)
    run_id = uuid.uuid4().hex[:8]
    batch_id = f"TEST-REPLAY-CUST-{run_id}"
    fixed_email = f"fixed.{run_id}@example.com"
    qid = _insert_quarantine(
        test_db_connection,
        batch_id,
        "customer_batch",
        {"customer_name": "Sarah Silva", "email": "invalid-email"},
        "email is malformed",
        "VALIDATION_ERROR",
        None,
    )

    try:
        # Uncorrected replay stays PENDING.
        bad = replay_quarantine_record(test_db_connection, qid)
        assert bad["outcome"] == "INVALID"

        # Corrected replay succeeds and flips status to RESOLVED.
        ok = replay_quarantine_record(
            test_db_connection,
            qid,
            payload_override={"customer_name": "Sarah Silva", "email": fixed_email},
        )
        assert ok["outcome"] == "RESOLVED"
        assert ok["load_outcome"] == "INSERTED"

        # Repeat replay skips cleanly without duplicating customer row.
        repeat = replay_quarantine_record(
            test_db_connection,
            qid,
            payload_override={"customer_name": "Sarah Silva", "email": fixed_email},
        )
        assert repeat["outcome"] == "SKIPPED_NOT_PENDING"

        with test_db_connection.cursor() as cursor:
            cursor.execute(
                "SELECT status, failure_reason, raw_record->>'email' "
                "FROM pipeline_quarantine WHERE quarantine_id = %s",
                (qid,),
            )
            assert cursor.fetchone() == (
                "RESOLVED",
                "email is malformed",
                "invalid-email",
            )
            cursor.execute(
                "SELECT COUNT(*) FROM customers WHERE email = %s", (fixed_email,)
            )
            assert cursor.fetchone() == (1,)
    finally:
        with test_db_connection.cursor() as cursor:
            cursor.execute("DELETE FROM customers WHERE email = %s", (fixed_email,))
            cursor.execute(
                "DELETE FROM pipeline_quarantine WHERE batch_id = %s", (batch_id,)
            )
            cursor.execute(
                "DELETE FROM pipeline_batches WHERE batch_id = %s", (batch_id,)
            )
        test_db_connection.commit()


@pytest.mark.integration
def test_replay_order_after_correction_and_idempotent_repeat(
    test_db_connection: psycopg.Connection,
) -> None:
    _setup(test_db_connection)
    run_id = uuid.uuid4().hex[:8]
    batch_id = f"TEST-REPLAY-ORD-{run_id}"
    order_id = 800000 + (int(run_id[:4], 16) % 100000)

    bad_order = {
        "order_id": order_id,
        "customer_id": None,
        "store_id": 1,
        "status": "COMPLETED",
        "order_total": 1000.00,
        "items": [{"product_id": 1, "quantity": 2, "unit_price": 450.00}],
    }
    good_order = dict(bad_order, order_total=900.00)
    qid = _insert_quarantine(
        test_db_connection,
        batch_id,
        "order_batch",
        bad_order,
        "order_total does not match calculated item total",
        "VALIDATION_ERROR",
        str(order_id),
    )

    try:
        # Bad FK stays PENDING.
        bad_fk = dict(
            good_order,
            items=[{"product_id": 99999, "quantity": 2, "unit_price": 450.00}],
        )
        fk_res = replay_quarantine_record(
            test_db_connection, qid, payload_override=bad_fk
        )
        assert fk_res["outcome"] == "FAILED_CONSTRAINT"

        ok = replay_quarantine_record(
            test_db_connection, qid, payload_override=good_order
        )
        assert ok["outcome"] == "RESOLVED"
        assert ok["load_outcome"] == "INSERTED"

        repeat = replay_quarantine_record(
            test_db_connection, qid, payload_override=good_order
        )
        assert repeat["outcome"] == "SKIPPED_NOT_PENDING"

        with test_db_connection.cursor() as cursor:
            cursor.execute(
                "SELECT COUNT(*) FROM orders WHERE order_id = %s", (order_id,)
            )
            assert cursor.fetchone() == (1,)
            cursor.execute(
                "SELECT COUNT(*) FROM order_items WHERE order_id = %s", (order_id,)
            )
            assert cursor.fetchone() == (1,)
            cursor.execute(
                "SELECT status, failure_reason FROM pipeline_quarantine "
                "WHERE quarantine_id = %s",
                (qid,),
            )
            assert cursor.fetchone() == (
                "RESOLVED",
                "order_total does not match calculated item total",
            )
    finally:
        with test_db_connection.cursor() as cursor:
            cursor.execute("DELETE FROM order_items WHERE order_id = %s", (order_id,))
            cursor.execute("DELETE FROM orders WHERE order_id = %s", (order_id,))
            cursor.execute(
                "DELETE FROM pipeline_quarantine WHERE batch_id = %s", (batch_id,)
            )
            cursor.execute(
                "DELETE FROM pipeline_batches WHERE batch_id = %s", (batch_id,)
            )
        test_db_connection.commit()


@pytest.mark.integration
def test_ignore_quarantine_and_bounded_list(
    test_db_connection: psycopg.Connection,
) -> None:
    _setup(test_db_connection)
    run_id = uuid.uuid4().hex[:8]
    batch_id = f"TEST-REPLAY-IGN-{run_id}"
    start_batch(test_db_connection, batch_id, "customer_batch", 2)
    quarantine_record(
        test_db_connection,
        "customer_batch",
        {"customer_name": "", "email": None},
        "customer_name is missing",
        "VALIDATION_ERROR",
        batch_id,
        "rec-1",
    )
    quarantine_record(
        test_db_connection,
        "customer_batch",
        {"customer_name": "", "email": None},
        "customer_name is missing",
        "VALIDATION_ERROR",
        batch_id,
        "rec-2",
    )
    test_db_connection.commit()

    try:
        limited = list_quarantine_records(
            test_db_connection, batch_id=batch_id, limit=1
        )
        assert len(limited) == 1
        qid = int(limited[0]["quarantine_id"])

        assert ignore_quarantine_record(test_db_connection, qid) is True
        assert ignore_quarantine_record(test_db_connection, qid) is False

        with test_db_connection.cursor() as cursor:
            cursor.execute(
                "SELECT status FROM pipeline_quarantine WHERE quarantine_id = %s",
                (qid,),
            )
            assert cursor.fetchone() == ("IGNORED",)
    finally:
        with test_db_connection.cursor() as cursor:
            cursor.execute(
                "DELETE FROM pipeline_quarantine WHERE batch_id = %s", (batch_id,)
            )
            cursor.execute(
                "DELETE FROM pipeline_batches WHERE batch_id = %s", (batch_id,)
            )
        test_db_connection.commit()
