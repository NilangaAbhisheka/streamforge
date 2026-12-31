"""Repository helpers for ``pipeline_runs`` and ``pipeline_stage_runs``."""

from datetime import UTC, datetime
from typing import Any

VALID_RUN_STATUSES = frozenset({"STARTED", "RUNNING", "SUCCEEDED", "FAILED"})
VALID_STAGE_STATUSES = frozenset({"STARTED", "SUCCEEDED", "FAILED", "SKIPPED"})


def _utc_now(ts: datetime | None) -> datetime:
    if ts is None:
        return datetime.now(UTC)
    if ts.tzinfo is None:
        return ts.replace(tzinfo=UTC)
    return ts.astimezone(UTC)


def start_pipeline_run(
    connection: Any,
    run_id: str,
    batch_prefix: str,
    *,
    started_at: datetime | None = None,
) -> None:
    """Insert a new ``pipeline_runs`` row with status ``STARTED``."""
    with connection.cursor() as cursor:
        cursor.execute(
            """
            INSERT INTO pipeline_runs (
                run_id,
                batch_prefix,
                status,
                started_at
            )
            VALUES (%s, %s, 'STARTED', %s)
            """,
            (run_id, batch_prefix, _utc_now(started_at)),
        )


def mark_pipeline_run_running(connection: Any, run_id: str) -> bool:
    """Transition a ``STARTED`` pipeline run to ``RUNNING``."""
    with connection.cursor() as cursor:
        cursor.execute(
            """
            UPDATE pipeline_runs
            SET status = 'RUNNING'
            WHERE run_id = %s
              AND status = 'STARTED'
            """,
            (run_id,),
        )
        return bool(cursor.rowcount == 1)


def complete_pipeline_run(
    connection: Any,
    run_id: str,
    duration_ms: int,
    *,
    exit_code: int = 0,
    completed_at: datetime | None = None,
) -> bool:
    """Transition a ``STARTED``/``RUNNING`` pipeline run to ``SUCCEEDED``."""
    with connection.cursor() as cursor:
        cursor.execute(
            """
            UPDATE pipeline_runs
            SET
                status = 'SUCCEEDED',
                completed_at = %s,
                duration_ms = %s,
                exit_code = %s
            WHERE run_id = %s
              AND status IN ('STARTED', 'RUNNING')
            """,
            (_utc_now(completed_at), max(int(duration_ms), 0), exit_code, run_id),
        )
        return bool(cursor.rowcount == 1)


def fail_pipeline_run(
    connection: Any,
    run_id: str,
    duration_ms: int,
    failure_stage: str,
    error_message: str,
    *,
    exit_code: int = 1,
    completed_at: datetime | None = None,
) -> bool:
    """Transition a ``STARTED``/``RUNNING`` pipeline run to ``FAILED``."""
    with connection.cursor() as cursor:
        cursor.execute(
            """
            UPDATE pipeline_runs
            SET
                status = 'FAILED',
                completed_at = %s,
                duration_ms = %s,
                exit_code = %s,
                failure_stage = %s,
                error_message = %s
            WHERE run_id = %s
              AND status IN ('STARTED', 'RUNNING')
            """,
            (
                _utc_now(completed_at),
                max(int(duration_ms), 0),
                exit_code,
                failure_stage,
                error_message,
                run_id,
            ),
        )
        return bool(cursor.rowcount == 1)


def start_stage_run(
    connection: Any,
    run_id: str,
    stage_name: str,
    *,
    batch_id: str | None = None,
    started_at: datetime | None = None,
) -> int:
    """Insert a new ``pipeline_stage_runs`` row with status ``STARTED``."""
    with connection.cursor() as cursor:
        cursor.execute(
            """
            INSERT INTO pipeline_stage_runs (
                run_id,
                stage_name,
                status,
                started_at,
                batch_id
            )
            VALUES (%s, %s, 'STARTED', %s, %s)
            RETURNING stage_run_id
            """,
            (run_id, stage_name, _utc_now(started_at), batch_id),
        )
        row = cursor.fetchone()
        assert row is not None
        return int(row[0])


def finish_stage_run(
    connection: Any,
    stage_run_id: int,
    status: str,
    duration_ms: int,
    *,
    records_received: int | None = None,
    records_processed: int | None = None,
    records_inserted: int | None = None,
    records_skipped: int | None = None,
    records_quarantined: int | None = None,
    error_message: str | None = None,
    completed_at: datetime | None = None,
) -> bool:
    """Finalize a ``STARTED`` stage run with duration, metrics, or error."""
    if status not in VALID_STAGE_STATUSES or status == "STARTED":
        raise ValueError(
            f"Invalid terminal stage status {status!r}; "
            "expected 'SUCCEEDED', 'FAILED', or 'SKIPPED'."
        )
    with connection.cursor() as cursor:
        cursor.execute(
            """
            UPDATE pipeline_stage_runs
            SET
                status = %s,
                completed_at = %s,
                duration_ms = %s,
                records_received = %s,
                records_processed = %s,
                records_inserted = %s,
                records_skipped = %s,
                records_quarantined = %s,
                error_message = %s
            WHERE stage_run_id = %s
              AND status = 'STARTED'
            """,
            (
                status,
                _utc_now(completed_at),
                max(int(duration_ms), 0),
                records_received,
                records_processed,
                records_inserted,
                records_skipped,
                records_quarantined,
                error_message,
                stage_run_id,
            ),
        )
        return bool(cursor.rowcount == 1)


def list_pipeline_runs(
    connection: Any,
    *,
    limit: int = 20,
) -> list[dict[str, Any]]:
    """Return recent pipeline runs ordered newest first."""
    if limit <= 0:
        raise ValueError("limit must be a positive integer.")
    with connection.cursor() as cursor:
        cursor.execute(
            """
            SELECT
                run_id,
                batch_prefix,
                status,
                started_at,
                completed_at,
                duration_ms,
                exit_code,
                failure_stage,
                error_message,
                created_at
            FROM pipeline_runs
            ORDER BY started_at DESC, created_at DESC
            LIMIT %s
            """,
            (limit,),
        )
        return [
            {
                "run_id": str(r[0]),
                "batch_prefix": r[1],
                "status": r[2],
                "started_at": r[3],
                "completed_at": r[4],
                "duration_ms": r[5],
                "exit_code": r[6],
                "failure_stage": r[7],
                "error_message": r[8],
                "created_at": r[9],
            }
            for r in cursor.fetchall()
        ]


def list_stage_runs(
    connection: Any,
    run_id: str,
) -> list[dict[str, Any]]:
    """Return all stage runs for ``run_id`` in execution order."""
    with connection.cursor() as cursor:
        cursor.execute(
            """
            SELECT
                stage_run_id,
                run_id,
                stage_name,
                status,
                started_at,
                completed_at,
                duration_ms,
                batch_id,
                records_received,
                records_processed,
                records_inserted,
                records_skipped,
                records_quarantined,
                error_message
            FROM pipeline_stage_runs
            WHERE run_id = %s
            ORDER BY stage_run_id
            """,
            (run_id,),
        )
        return [
            {
                "stage_run_id": int(r[0]),
                "run_id": str(r[1]),
                "stage_name": r[2],
                "status": r[3],
                "started_at": r[4],
                "completed_at": r[5],
                "duration_ms": r[6],
                "batch_id": r[7],
                "records_received": r[8],
                "records_processed": r[9],
                "records_inserted": r[10],
                "records_skipped": r[11],
                "records_quarantined": r[12],
                "error_message": r[13],
            }
            for r in cursor.fetchall()
        ]
