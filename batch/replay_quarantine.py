"""CLI tool to inspect, ignore, and safely replay quarantined records.

Usage (from repository root):
    python -m batch.replay_quarantine --list
    python -m batch.replay_quarantine --list --source order_batch --limit 20
    python -m batch.replay_quarantine --ignore 42
    python -m batch.replay_quarantine --replay 42 --dry-run
    python -m batch.replay_quarantine --replay 42 --payload corrected_order.json

Supported replay sources: ``customer_batch`` and ``order_batch``.
``fact_sales_batch`` quarantine rows are not directly replayed because fact
rows must be rebuilt from authoritative OLTP orders via ``batch.load_fact_sales``.
Original ``pipeline_quarantine`` diagnostics (``raw_record``, ``failure_reason``,
``failure_type``, ``batch_id``) and original ``pipeline_batches`` rows are
never overwritten.
"""

import argparse
import json
import sys
from pathlib import Path
from typing import Any

from psycopg.errors import ForeignKeyViolation, UniqueViolation

from batch.connection import get_connection
from batch.customer_validators import normalize_email, validate_customer
from batch.load_customers import load_valid_customer
from batch.load_orders import insert_order, insert_order_items, order_already_loaded
from batch.logging_config import configure_logging, get_logger
from batch.ops_repo import (
    get_quarantine_record,
    list_quarantine_records,
    update_quarantine_status,
)
from batch.order_validators import validate_order

logger = get_logger(__name__)

SUPPORTED_REPLAY_SOURCES = frozenset({"customer_batch", "order_batch"})
REPLAY_SAVEPOINT_NAME = "quarantine_replay_record"
VALID_LIST_STATUSES = ("PENDING", "RESOLVED", "IGNORED")


def _load_payload_override(payload_path: Path) -> dict[str, Any]:
    with payload_path.open(encoding="utf-8") as handle:
        data = json.load(handle)
    if not isinstance(data, dict):
        raise ValueError("Correction payload JSON must be a single object.")
    return data


def _validate_for_source(source: str, payload: dict[str, Any]) -> dict[str, Any]:
    if source == "customer_batch":
        return validate_customer(payload)
    if source == "order_batch":
        return validate_order(payload)
    raise ValueError(
        f"Replay is not supported for source {source!r}. "
        f"Supported sources: {', '.join(sorted(SUPPORTED_REPLAY_SOURCES))}."
    )


def _apply_replay_record(
    connection: Any,
    source: str,
    payload: dict[str, Any],
) -> str:
    """Persist one validated payload using existing loader helpers.

    Returns ``'INSERTED'`` or ``'ALREADY_EXISTS'`` on success.
    """
    if source == "customer_batch":
        normalized = {
            "customer_name": payload["customer_name"],
            "email": normalize_email(payload.get("email")),
        }
        load_valid_customer(connection, normalized)
        return "INSERTED"

    if source == "order_batch":
        if order_already_loaded(connection, payload["order_id"]):
            return "ALREADY_EXISTS"
        insert_order(connection, payload)
        insert_order_items(connection, payload)
        return "INSERTED"

    raise ValueError(f"Replay is not supported for source {source!r}.")


def ignore_quarantine_record(connection: Any, quarantine_id: int) -> bool:
    """Mark a ``PENDING`` quarantine record as ``IGNORED`` atomically."""
    record = get_quarantine_record(connection, quarantine_id, for_update=True)
    if record is None:
        connection.rollback()
        raise LookupError(f"Quarantine record {quarantine_id} not found.")
    if record["status"] != "PENDING":
        connection.rollback()
        logger.info(
            "quarantine_ignore_skipped quarantine_id=%s status=%s",
            quarantine_id,
            record["status"],
        )
        return False

    updated = update_quarantine_status(connection, quarantine_id, "IGNORED")
    connection.commit()
    logger.info("quarantine_ignored quarantine_id=%s", quarantine_id)
    return updated


def replay_quarantine_record(
    connection: Any,
    quarantine_id: int,
    *,
    payload_override: dict[str, Any] | None = None,
    dry_run: bool = False,
) -> dict[str, Any]:
    """Validate and replay a single ``PENDING`` quarantine record.

    Uses ``SELECT ... FOR UPDATE`` to prevent concurrent duplicate replay,
    preserves original diagnostics, and updates status to ``RESOLVED`` only
    when the target record succeeds (or already exists for orders).
    """
    record = get_quarantine_record(connection, quarantine_id, for_update=not dry_run)
    if record is None:
        if not dry_run:
            connection.rollback()
        raise LookupError(f"Quarantine record {quarantine_id} not found.")

    source = record["source"]
    if record["status"] != "PENDING":
        if not dry_run:
            connection.rollback()
        logger.info(
            "quarantine_replay_skipped quarantine_id=%s status=%s",
            quarantine_id,
            record["status"],
        )
        return {
            "quarantine_id": quarantine_id,
            "source": source,
            "outcome": "SKIPPED_NOT_PENDING",
            "status": record["status"],
        }

    if source not in SUPPORTED_REPLAY_SOURCES:
        if not dry_run:
            connection.rollback()
        raise ValueError(
            f"Replay is not supported for source {source!r}. "
            f"Supported sources: {', '.join(sorted(SUPPORTED_REPLAY_SOURCES))}."
        )

    payload = payload_override if payload_override is not None else record["raw_record"]
    if not isinstance(payload, dict):
        if not dry_run:
            connection.rollback()
        return {
            "quarantine_id": quarantine_id,
            "source": source,
            "outcome": "INVALID",
            "errors": ["payload must be a JSON object"],
        }

    validation = _validate_for_source(source, payload)
    if not validation["valid"]:
        if not dry_run:
            connection.rollback()
        logger.warning(
            "quarantine_replay_invalid quarantine_id=%s source=%s errors=%s",
            quarantine_id,
            source,
            validation["errors"],
        )
        return {
            "quarantine_id": quarantine_id,
            "source": source,
            "outcome": "INVALID",
            "errors": validation["errors"],
        }

    if dry_run:
        logger.info(
            "quarantine_replay_dry_run_ok quarantine_id=%s source=%s",
            quarantine_id,
            source,
        )
        return {
            "quarantine_id": quarantine_id,
            "source": source,
            "outcome": "DRY_RUN_VALID",
        }

    try:
        with connection.cursor() as cursor:
            cursor.execute(f"SAVEPOINT {REPLAY_SAVEPOINT_NAME}")
        load_outcome = _apply_replay_record(connection, source, payload)
        with connection.cursor() as cursor:
            cursor.execute(f"RELEASE SAVEPOINT {REPLAY_SAVEPOINT_NAME}")

        updated = update_quarantine_status(connection, quarantine_id, "RESOLVED")
        if not updated:
            connection.rollback()
            return {
                "quarantine_id": quarantine_id,
                "source": source,
                "outcome": "SKIPPED_NOT_PENDING",
            }
        connection.commit()
        logger.info(
            "quarantine_replayed quarantine_id=%s source=%s load_outcome=%s",
            quarantine_id,
            source,
            load_outcome,
        )
        return {
            "quarantine_id": quarantine_id,
            "source": source,
            "outcome": "RESOLVED",
            "load_outcome": load_outcome,
        }
    except (UniqueViolation, ForeignKeyViolation) as exc:
        with connection.cursor() as cursor:
            cursor.execute(f"ROLLBACK TO SAVEPOINT {REPLAY_SAVEPOINT_NAME}")
            cursor.execute(f"RELEASE SAVEPOINT {REPLAY_SAVEPOINT_NAME}")
        connection.rollback()
        logger.warning(
            "quarantine_replay_constraint_failed quarantine_id=%s source=%s error=%s",
            quarantine_id,
            source,
            type(exc).__name__,
        )
        return {
            "quarantine_id": quarantine_id,
            "source": source,
            "outcome": "FAILED_CONSTRAINT",
            "errors": [str(exc)],
        }
    except Exception:
        connection.rollback()
        logger.exception(
            "quarantine_replay_error quarantine_id=%s source=%s",
            quarantine_id,
            source,
        )
        raise


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Inspect, ignore, or replay StreamForge quarantine records."
    )
    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument(
        "--list",
        action="store_true",
        help="List quarantine records matching the provided filters.",
    )
    action.add_argument(
        "--ignore",
        type=int,
        metavar="QUARANTINE_ID",
        help="Mark a PENDING quarantine record as IGNORED.",
    )
    action.add_argument(
        "--replay",
        type=int,
        metavar="QUARANTINE_ID",
        help="Validate and replay a single PENDING quarantine record.",
    )

    parser.add_argument(
        "--source",
        choices=sorted(SUPPORTED_REPLAY_SOURCES | {"fact_sales_batch"}),
        help="Filter --list by source.",
    )
    parser.add_argument(
        "--batch-id",
        help="Filter --list by original batch_id.",
    )
    parser.add_argument(
        "--status",
        choices=VALID_LIST_STATUSES,
        default="PENDING",
        help="Filter --list by quarantine status (default: PENDING).",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=100,
        help="Maximum number of rows returned by --list (default: 100).",
    )
    parser.add_argument(
        "--payload",
        type=Path,
        help="Path to corrected JSON object file for --replay.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Validate --replay payload without writing to PostgreSQL.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    configure_logging()
    args = build_parser().parse_args(argv)

    if args.list and args.limit <= 0:
        logger.error("invalid_argument name=limit reason=must_be_positive")
        return 2
    if args.ignore is not None and args.ignore <= 0:
        logger.error("invalid_argument name=ignore reason=must_be_positive")
        return 2
    if args.replay is not None and args.replay <= 0:
        logger.error("invalid_argument name=replay reason=must_be_positive")
        return 2

    payload_override: dict[str, Any] | None = None
    if args.payload is not None:
        if args.replay is None:
            logger.error("invalid_argument name=payload reason=requires_replay")
            return 2
        if not args.payload.is_file():
            logger.error(
                "invalid_argument name=payload path=%s reason=not_found", args.payload
            )
            return 2
        try:
            payload_override = _load_payload_override(args.payload)
        except (OSError, json.JSONDecodeError, ValueError) as exc:
            logger.error("invalid_payload error=%s", exc)
            return 2

    connection = get_connection()
    try:
        if args.list:
            rows = list_quarantine_records(
                connection,
                status=args.status,
                source=args.source,
                batch_id=args.batch_id,
                limit=args.limit,
            )
            logger.info("quarantine_list count=%s status=%s", len(rows), args.status)
            for row in rows:
                print(
                    f"id={row['quarantine_id']} source={row['source']} "
                    f"batch_id={row['batch_id']} status={row['status']} "
                    f"type={row['failure_type']} reason={row['failure_reason']}"
                )
            return 0

        if args.ignore is not None:
            try:
                ignore_quarantine_record(connection, args.ignore)
            except LookupError as exc:
                logger.error("quarantine_not_found error=%s", exc)
                return 1
            return 0

        result = replay_quarantine_record(
            connection,
            args.replay,
            payload_override=payload_override,
            dry_run=args.dry_run,
        )
        print(json.dumps(result))
        if result["outcome"] in {"RESOLVED", "DRY_RUN_VALID", "SKIPPED_NOT_PENDING"}:
            return 0
        return 1
    except (LookupError, ValueError) as exc:
        logger.error("quarantine_replay_failed error=%s", exc)
        return 1
    finally:
        connection.close()


if __name__ == "__main__":
    sys.exit(main())
