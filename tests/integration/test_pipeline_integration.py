import uuid
from decimal import Decimal
from pathlib import Path
from unittest.mock import MagicMock

import psycopg
import pytest

from batch import pipeline
from batch.migrate import apply_migrations
from tests.integration.conftest import SEED_SQL_PATH


def _ensure_schema_and_seed(conn: psycopg.Connection) -> None:
    apply_migrations(conn)
    seed_sql = SEED_SQL_PATH.read_text(encoding="utf-8")
    with conn.cursor() as cursor:
        cursor.execute(seed_sql)
    conn.commit()


def _cleanup_pipeline_run(
    conn: psycopg.Connection,
    batch_prefix: str,
    starting_order_id: int,
    order_count: int,
) -> None:
    order_ids = list(range(starting_order_id, starting_order_id + order_count))
    batch_ids = [
        f"{batch_prefix}-customers",
        f"{batch_prefix}-orders",
        f"{batch_prefix}-fact-sales",
    ]
    with conn.cursor() as cursor:
        cursor.execute("DELETE FROM fact_sales WHERE order_id = ANY(%s)", (order_ids,))
        cursor.execute("DELETE FROM order_items WHERE order_id = ANY(%s)", (order_ids,))
        cursor.execute("DELETE FROM orders WHERE order_id = ANY(%s)", (order_ids,))
        cursor.execute(
            "DELETE FROM pipeline_quarantine WHERE batch_id = ANY(%s)", (batch_ids,)
        )
        cursor.execute(
            "DELETE FROM pipeline_batches WHERE batch_id = ANY(%s)", (batch_ids,)
        )
    conn.commit()


@pytest.mark.integration
def test_unified_pipeline_end_to_end_and_safe_rerun(
    test_db_connection: psycopg.Connection,
    tmp_path: Path,
) -> None:
    _ensure_schema_and_seed(test_db_connection)
    run_id = uuid.uuid4().hex[:8]
    prefix = f"TEST-PIPE-{run_id}"
    start_oid = 850000 + (int(run_id[:4], 16) % 10000)
    orders_count = 6

    try:
        exit_code = pipeline.main(
            [
                "--batch-prefix",
                prefix,
                "--output-dir",
                str(tmp_path),
                "--customers",
                "3",
                "--orders",
                str(orders_count),
                "--seed",
                "123",
                "--starting-order-id",
                str(start_oid),
                "--invalid-rate",
                "0.0",
            ]
        )
        assert exit_code == 0

        with test_db_connection.cursor() as cursor:
            cursor.execute(
                "SELECT batch_id, status FROM pipeline_batches "
                "WHERE batch_id = ANY(%s) ORDER BY batch_id",
                (
                    [
                        f"{prefix}-customers",
                        f"{prefix}-orders",
                        f"{prefix}-fact-sales",
                    ],
                ),
            )
            assert cursor.fetchall() == [
                (f"{prefix}-customers", "COMPLETED"),
                (f"{prefix}-fact-sales", "COMPLETED"),
                (f"{prefix}-orders", "COMPLETED"),
            ]

        # Re-running with the same batch prefix skips completed batches cleanly.
        rerun_exit = pipeline.main(
            [
                "--batch-prefix",
                prefix,
                "--output-dir",
                str(tmp_path),
                "--customers",
                "3",
                "--orders",
                str(orders_count),
                "--seed",
                "123",
                "--starting-order-id",
                str(start_oid),
                "--invalid-rate",
                "0.0",
                "--overwrite",
            ]
        )
        assert rerun_exit == 0
    finally:
        _cleanup_pipeline_run(test_db_connection, prefix, start_oid, orders_count)


@pytest.mark.integration
def test_unified_pipeline_stops_on_stage_failure_and_dq_failure(
    test_db_connection: psycopg.Connection,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _ensure_schema_and_seed(test_db_connection)
    run_id = uuid.uuid4().hex[:8]
    prefix_fail = f"TEST-PIPE-FAIL-{run_id}"
    prefix_dq = f"TEST-PIPE-DQ-{run_id}"
    start_oid = 870000 + (int(run_id[:4], 16) % 10000)

    try:
        # 1) Failing during load_orders must prevent load_fact_sales and DQ.
        fact_spy = MagicMock()
        monkeypatch.setattr(pipeline, "load_fact_sales", fact_spy)
        monkeypatch.setattr(
            pipeline,
            "load_orders",
            MagicMock(side_effect=RuntimeError("order stage boom")),
        )
        exit_fail = pipeline.main(
            [
                "--batch-prefix",
                prefix_fail,
                "--output-dir",
                str(tmp_path / "fail"),
                "--customers",
                "2",
                "--orders",
                "2",
                "--seed",
                "9",
                "--starting-order-id",
                str(start_oid),
            ]
        )
        assert exit_fail == 1
        fact_spy.assert_not_called()

        # 2) Failed final quality check must return non-zero.
        monkeypatch.undo()
        bad_dq = {
            "null_violations": 1,
            "duplicate_order_items": 0,
            "orphan_fk_rows": 0,
            "ineligible_status_rows": 0,
            "eligible_item_count": 1,
            "matched_fact_count": 1,
            "eligible_amount": Decimal("100.00"),
            "matched_fact_amount": Decimal("100.00"),
            "reconciled": True,
        }
        monkeypatch.setattr(pipeline, "_run_quality_checks_stage", lambda: bad_dq)
        exit_dq = pipeline.main(
            [
                "--batch-prefix",
                prefix_dq,
                "--output-dir",
                str(tmp_path / "dq"),
                "--customers",
                "2",
                "--orders",
                "2",
                "--seed",
                "9",
                "--starting-order-id",
                str(start_oid + 100),
            ]
        )
        assert exit_dq == 1
    finally:
        _cleanup_pipeline_run(test_db_connection, prefix_fail, start_oid, 2)
        _cleanup_pipeline_run(test_db_connection, prefix_dq, start_oid + 100, 2)
