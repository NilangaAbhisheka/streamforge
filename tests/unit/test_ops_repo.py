from decimal import Decimal
from unittest.mock import MagicMock

import pytest

from batch.ops_repo import (
    batch_already_completed,
    complete_batch,
    fail_batch,
    quarantine_record,
    record_batch_failure,
    start_batch,
)


def _mock_conn(fetchone_value=None, rowcount: int = 1):
    cursor = MagicMock()
    cursor.fetchone.return_value = fetchone_value
    cursor.rowcount = rowcount
    cursor_cm = MagicMock()
    cursor_cm.__enter__.return_value = cursor
    cursor_cm.__exit__.return_value = False
    conn = MagicMock()
    conn.cursor.return_value = cursor_cm
    return conn, cursor


@pytest.mark.unit
def test_batch_already_completed_with_and_without_pipeline_scope() -> None:
    conn, cursor = _mock_conn(fetchone_value=(1,))
    assert batch_already_completed(conn, "B-1") is True
    sql, params = cursor.execute.call_args.args
    assert "status = 'COMPLETED'" in sql
    assert "pipeline_name" not in sql
    assert params == ("B-1",)

    conn2, cursor2 = _mock_conn(fetchone_value=None)
    assert batch_already_completed(conn2, "B-2", "order_batch") is False
    sql2, params2 = cursor2.execute.call_args.args
    assert "pipeline_name = %s" in sql2
    assert params2 == ("B-2", "order_batch")


@pytest.mark.unit
def test_start_batch_executes_parameterized_insert() -> None:
    conn, cursor = _mock_conn()
    start_batch(conn, "B-10", "customer_batch", 5)
    sql, params = cursor.execute.call_args.args
    assert "INSERT INTO pipeline_batches" in sql
    assert "'STARTED'" in sql
    assert params == ("B-10", "customer_batch", 5)


@pytest.mark.unit
def test_complete_batch_guards_started_status() -> None:
    conn, cursor = _mock_conn(rowcount=1)
    assert complete_batch(conn, "B-10", 3, 1, 1) is True
    sql, params = cursor.execute.call_args.args
    assert "AND status = 'STARTED'" in sql
    assert params == (3, 1, 1, "B-10")

    conn_miss, _ = _mock_conn(rowcount=0)
    assert complete_batch(conn_miss, "B-10", 3, 1, 1) is False


@pytest.mark.unit
def test_fail_batch_update_and_upsert_modes() -> None:
    conn, cursor = _mock_conn(rowcount=1)
    assert fail_batch(conn, "B-10") is True
    sql, params = cursor.execute.call_args.args
    assert "UPDATE pipeline_batches" in sql
    assert "AND status = 'STARTED'" in sql
    assert params == ("B-10",)

    conn2, cursor2 = _mock_conn(rowcount=1)
    assert (
        fail_batch(conn2, "B-11", pipeline_name="order_batch", records_received=4)
        is True
    )
    sql2, params2 = cursor2.execute.call_args.args
    assert "INSERT INTO pipeline_batches" in sql2
    assert "ON CONFLICT (batch_id) DO UPDATE" in sql2
    assert "WHERE pipeline_batches.status = 'STARTED'" in sql2
    assert params2 == ("B-11", "order_batch", 4)


@pytest.mark.unit
def test_record_batch_failure_commits_and_swallows_recording_errors(
    caplog: pytest.LogCaptureFixture,
) -> None:
    conn, _ = _mock_conn(rowcount=1)
    record_batch_failure(conn, "B-12", "order_batch", 2)
    conn.commit.assert_called_once()

    failing_conn, failing_cursor = _mock_conn()
    failing_cursor.execute.side_effect = RuntimeError("db lost")
    with caplog.at_level("ERROR", logger="batch.ops_repo"):
        record_batch_failure(failing_conn, "B-13", "order_batch", 2)
    failing_conn.rollback.assert_called_once()
    assert "batch_failure_recording_failed" in caplog.text


@pytest.mark.unit
def test_quarantine_record_serializes_decimal_and_uses_conflict_guard() -> None:
    conn, cursor = _mock_conn(rowcount=1)
    inserted = quarantine_record(
        conn,
        "order_batch",
        {"order_id": 1004, "order_total": Decimal("1000.00")},
        "total mismatch",
        "VALIDATION_ERROR",
        "B-14",
        source_record_id="1004",
    )
    assert inserted is True
    sql, params = cursor.execute.call_args.args
    assert "ON CONFLICT" in sql
    assert "DO NOTHING" in sql
    assert params[0] == "order_batch"
    assert params[1] == "1004"
    assert params[3] == "total mismatch"
    assert params[4] == "VALIDATION_ERROR"
    assert params[5] == "B-14"

    dup_conn, _ = _mock_conn(rowcount=0)
    assert (
        quarantine_record(
            dup_conn,
            "order_batch",
            {"order_id": 1004},
            "new reason",
            "VALIDATION_ERROR",
            "B-14",
            source_record_id="1004",
        )
        is False
    )
