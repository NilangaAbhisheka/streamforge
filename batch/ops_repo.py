"""Shared persistence operations for pipeline_batches and pipeline_quarantine."""

import json
from typing import Any

from psycopg.types.json import Jsonb

from batch.logging_config import get_logger

logger = get_logger(__name__)

VALID_QUARANTINE_RESOLUTION_STATUSES = frozenset({"RESOLVED", "IGNORED"})


def batch_already_completed(
    connection: Any,
    batch_id: str,
    pipeline_name: str | None = None,
) -> bool:
    """Return True if ``batch_id`` is already recorded with status ``COMPLETED``.

    When ``pipeline_name`` is provided, the lookup is scoped to that pipeline.
    """
    with connection.cursor() as cursor:
        if pipeline_name is None:
            cursor.execute(
                """
                SELECT 1
                FROM pipeline_batches
                WHERE batch_id = %s
                  AND status = 'COMPLETED'
                """,
                (batch_id,),
            )
        else:
            cursor.execute(
                """
                SELECT 1
                FROM pipeline_batches
                WHERE batch_id = %s
                  AND pipeline_name = %s
                  AND status = 'COMPLETED'
                """,
                (batch_id, pipeline_name),
            )
        return cursor.fetchone() is not None


def start_batch(
    connection: Any,
    batch_id: str,
    pipeline_name: str,
    records_received: int,
) -> None:
    """Insert a new ``pipeline_batches`` row with status ``STARTED``."""
    with connection.cursor() as cursor:
        cursor.execute(
            """
            INSERT INTO pipeline_batches (
                batch_id,
                pipeline_name,
                records_received,
                status
            )
            VALUES (%s, %s, %s, 'STARTED')
            """,
            (batch_id, pipeline_name, records_received),
        )


def complete_batch(
    connection: Any,
    batch_id: str,
    records_processed: int,
    records_quarantined: int,
    records_skipped: int = 0,
) -> bool:
    """Mark a ``STARTED`` batch as ``COMPLETED`` with final record counts.

    Returns True if a ``STARTED`` batch row was updated, False otherwise.
    Never overwrites an already-``COMPLETED`` or ``FAILED`` batch.
    """
    with connection.cursor() as cursor:
        cursor.execute(
            """
            UPDATE pipeline_batches
            SET
                completed_at = CURRENT_TIMESTAMP,
                status = 'COMPLETED',
                records_processed = %s,
                records_quarantined = %s,
                records_skipped = %s
            WHERE batch_id = %s
              AND status = 'STARTED'
            """,
            (
                records_processed,
                records_quarantined,
                records_skipped,
                batch_id,
            ),
        )
        return bool(cursor.rowcount == 1)


def fail_batch(
    connection: Any,
    batch_id: str,
    *,
    pipeline_name: str | None = None,
    records_received: int | None = None,
) -> bool:
    """Persist ``FAILED`` status for ``batch_id`` without overwriting ``COMPLETED``.

    When ``pipeline_name`` and ``records_received`` are supplied, inserts a
    ``FAILED`` row if no row exists (for example, after the main transaction
    rolled back before ``start_batch`` was committed). Returns True if a row
    was inserted or transitioned from ``STARTED`` to ``FAILED``.
    """
    with connection.cursor() as cursor:
        if pipeline_name is not None and records_received is not None:
            cursor.execute(
                """
                INSERT INTO pipeline_batches (
                    batch_id,
                    pipeline_name,
                    completed_at,
                    status,
                    records_received
                )
                VALUES (%s, %s, CURRENT_TIMESTAMP, 'FAILED', %s)
                ON CONFLICT (batch_id) DO UPDATE
                SET
                    completed_at = CURRENT_TIMESTAMP,
                    status = 'FAILED'
                WHERE pipeline_batches.status = 'STARTED'
                """,
                (batch_id, pipeline_name, records_received),
            )
        else:
            cursor.execute(
                """
                UPDATE pipeline_batches
                SET
                    completed_at = CURRENT_TIMESTAMP,
                    status = 'FAILED'
                WHERE batch_id = %s
                  AND status = 'STARTED'
                """,
                (batch_id,),
            )
        return bool(cursor.rowcount == 1)


def record_batch_failure(
    connection: Any,
    batch_id: str,
    pipeline_name: str,
    records_received: int,
) -> None:
    """Best-effort persistence of a ``FAILED`` batch after rollback.

    Commits in its own short transaction and logs (never raises) if failure
    recording itself fails, so the caller's original exception is preserved.
    """
    try:
        fail_batch(
            connection,
            batch_id,
            pipeline_name=pipeline_name,
            records_received=records_received,
        )
        connection.commit()
    except Exception:
        try:
            connection.rollback()
        except Exception:
            pass
        logger.exception("batch_failure_recording_failed batch_id=%s", batch_id)


def quarantine_record(
    connection: Any,
    source: str,
    raw_record: Any,
    failure_reason: str,
    failure_type: str,
    batch_id: str,
    source_record_id: str | None = None,
) -> bool:
    """Insert a quarantined record with ``ON CONFLICT DO NOTHING``.

    Uses the existing ``(source, batch_id, source_record_id)`` unique
    constraint so duplicate insertions do not overwrite existing diagnostics.
    Returns True if a new row was inserted, False if skipped on conflict.
    """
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
            ON CONFLICT (
                source,
                batch_id,
                source_record_id
            )
            DO NOTHING
            """,
            (
                source,
                source_record_id,
                Jsonb(
                    raw_record,
                    dumps=lambda value: json.dumps(value, default=str),
                ),
                failure_reason,
                failure_type,
                batch_id,
            ),
        )
        return bool(cursor.rowcount == 1)


def _row_to_quarantine_dict(row: tuple[Any, ...]) -> dict[str, Any]:
    return {
        "quarantine_id": row[0],
        "source": row[1],
        "source_record_id": row[2],
        "raw_record": row[3],
        "failure_reason": row[4],
        "failure_type": row[5],
        "batch_id": row[6],
        "status": row[7],
        "created_at": row[8],
    }


def list_quarantine_records(
    connection: Any,
    *,
    status: str | None = "PENDING",
    source: str | None = None,
    batch_id: str | None = None,
    limit: int = 100,
) -> list[dict[str, Any]]:
    """List quarantine records with bounded ``limit`` ordered by ``quarantine_id``."""
    if limit <= 0:
        raise ValueError("limit must be a positive integer")

    clauses: list[str] = []
    params: list[Any] = []

    if status is not None:
        clauses.append("status = %s")
        params.append(status)
    if source is not None:
        clauses.append("source = %s")
        params.append(source)
    if batch_id is not None:
        clauses.append("batch_id = %s")
        params.append(batch_id)

    where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
    params.append(limit)

    with connection.cursor() as cursor:
        cursor.execute(
            f"""
            SELECT
                quarantine_id,
                source,
                source_record_id,
                raw_record,
                failure_reason,
                failure_type,
                batch_id,
                status,
                created_at
            FROM pipeline_quarantine
            {where_sql}
            ORDER BY quarantine_id
            LIMIT %s
            """,
            tuple(params),
        )
        return [_row_to_quarantine_dict(row) for row in cursor.fetchall()]


def get_quarantine_record(
    connection: Any,
    quarantine_id: int,
    *,
    for_update: bool = False,
) -> dict[str, Any] | None:
    """Fetch a single quarantine record by ID, optionally locking it for replay."""
    lock_clause = " FOR UPDATE" if for_update else ""
    with connection.cursor() as cursor:
        cursor.execute(
            f"""
            SELECT
                quarantine_id,
                source,
                source_record_id,
                raw_record,
                failure_reason,
                failure_type,
                batch_id,
                status,
                created_at
            FROM pipeline_quarantine
            WHERE quarantine_id = %s{lock_clause}
            """,
            (quarantine_id,),
        )
        row = cursor.fetchone()
        return _row_to_quarantine_dict(row) if row is not None else None


def update_quarantine_status(
    connection: Any,
    quarantine_id: int,
    new_status: str,
) -> bool:
    """Transition a ``PENDING`` quarantine record to ``RESOLVED`` or ``IGNORED``.

    Preserves ``raw_record``, ``failure_reason``, ``failure_type``, and
    ``batch_id`` untouched. Returns True only if a ``PENDING`` row changed.
    """
    if new_status not in VALID_QUARANTINE_RESOLUTION_STATUSES:
        raise ValueError(
            f"Unsupported quarantine resolution status: {new_status!r}. "
            "Expected 'RESOLVED' or 'IGNORED'."
        )

    with connection.cursor() as cursor:
        cursor.execute(
            """
            UPDATE pipeline_quarantine
            SET status = %s
            WHERE quarantine_id = %s
              AND status = 'PENDING'
            """,
            (new_status, quarantine_id),
        )
        return bool(cursor.rowcount == 1)
