import uuid
from decimal import Decimal
from pathlib import Path
from unittest.mock import MagicMock

import psycopg
import pytest

from batch import pipeline
from batch.migrate import apply_migrations
from batch.observability_repo import list_pipeline_runs, list_stage_runs
from tests.integration.conftest import SEED_SQL_PATH


def _ensure_schema_and_seed(conn: psycopg.Connection) -> None:
    apply_migrations(conn)
    seed_sql = SEED_SQL_PATH.read_text(encoding="utf-8")
    with conn.cursor() as cursor:
        cursor.execute(seed_sql)
    conn.commit()


def _cleanup_obs_run(
    conn: psycopg.Connection,
    run_id: str | None,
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
        if run_id is not None:
            cursor.execute("DELETE FROM pipeline_runs WHERE run_id = %s", (run_id,))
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
def test_migration_003_creates_observability_tables_and_indexes(
    test_db_connection: psycopg.Connection,
) -> None:
    _ensure_schema_and_seed(test_db_connection)
    with test_db_connection.cursor() as cursor:
        cursor.execute(
            "SELECT version FROM schema_migrations "
            "WHERE version = '003_pipeline_observability.sql'"
        )
        assert cursor.fetchone() == ("003_pipeline_observability.sql",)

        cursor.execute(
            "SELECT table_name FROM information_schema.tables "
            "WHERE table_schema = 'public' AND table_name = ANY(%s) "
            "ORDER BY table_name",
            (["pipeline_runs", "pipeline_stage_runs"],),
        )
        assert [r[0] for r in cursor.fetchall()] == [
            "pipeline_runs",
            "pipeline_stage_runs",
        ]

        cursor.execute(
            "SELECT indexname FROM pg_indexes "
            "WHERE schemaname = 'public' AND indexname = ANY(%s) "
            "ORDER BY indexname",
            (
                [
                    "idx_pipeline_runs_batch_prefix",
                    "idx_pipeline_runs_started_at",
                    "idx_pipeline_stage_runs_run_id",
                ],
            ),
        )
        assert [r[0] for r in cursor.fetchall()] == [
            "idx_pipeline_runs_batch_prefix",
            "idx_pipeline_runs_started_at",
            "idx_pipeline_stage_runs_run_id",
        ]


@pytest.mark.integration
def test_pipeline_records_succeeded_and_skipped_rerun_history(
    test_db_connection: psycopg.Connection,
    tmp_path: Path,
) -> None:
    _ensure_schema_and_seed(test_db_connection)
    run_id_hex = uuid.uuid4().hex[:8]
    prefix = f"TEST-OBS-{run_id_hex}"
    start_oid = 910000 + (int(run_id_hex[:4], 16) % 10000)
    run1_id: str | None = None
    run2_id: str | None = None

    try:
        s1 = pipeline.run_pipeline(
            batch_prefix=prefix,
            output_dir=tmp_path / "r1",
            customers_count=3,
            orders_count=5,
            seed=77,
            starting_order_id=start_oid,
            invalid_rate=0.0,
        )
        run1_id = s1["run_id"]
        assert s1["quality_checks_passed"] is True

        runs = list_pipeline_runs(test_db_connection, limit=10)
        matched = [r for r in runs if r["run_id"] == run1_id]
        assert len(matched) == 1
        assert matched[0]["status"] == "SUCCEEDED"
        assert matched[0]["exit_code"] == 0
        assert matched[0]["duration_ms"] >= 0
        assert matched[0]["failure_stage"] is None

        stages1 = list_stage_runs(test_db_connection, run1_id)
        assert [s["stage_name"] for s in stages1] == [
            "generate",
            "load_customers",
            "sync_dimensions",
            "load_orders",
            "load_fact_sales",
            "quality_checks",
        ]
        assert all(s["status"] == "SUCCEEDED" for s in stages1)
        assert all(s["duration_ms"] >= 0 for s in stages1)

        # Rerun with same prefix skips already-completed fact batch cleanly.
        s2 = pipeline.run_pipeline(
            batch_prefix=prefix,
            output_dir=tmp_path / "r2",
            customers_count=3,
            orders_count=5,
            seed=77,
            starting_order_id=start_oid,
            invalid_rate=0.0,
        )
        run2_id = s2["run_id"]
        stages2 = {
            s["stage_name"]: s for s in list_stage_runs(test_db_connection, run2_id)
        }
        assert stages2["load_fact_sales"]["status"] == "SKIPPED"
        assert stages2["quality_checks"]["status"] == "SUCCEEDED"
    finally:
        _cleanup_obs_run(test_db_connection, run1_id, prefix, start_oid, 5)
        if run2_id is not None:
            with test_db_connection.cursor() as cursor:
                cursor.execute(
                    "DELETE FROM pipeline_runs WHERE run_id = %s", (run2_id,)
                )
            test_db_connection.commit()


@pytest.mark.integration
def test_pipeline_records_failed_run_and_stage_details(
    test_db_connection: psycopg.Connection,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _ensure_schema_and_seed(test_db_connection)
    run_id_hex = uuid.uuid4().hex[:8]
    prefix = f"TEST-OBS-FAIL-{run_id_hex}"
    start_oid = 930000 + (int(run_id_hex[:4], 16) % 10000)
    failed_run_id: str | None = None

    monkeypatch.setattr(
        pipeline,
        "load_orders",
        MagicMock(side_effect=RuntimeError("simulated order crash")),
    )

    try:
        with pytest.raises(pipeline.PipelineStageError, match="load_orders"):
            pipeline.run_pipeline(
                batch_prefix=prefix,
                output_dir=tmp_path,
                customers_count=2,
                orders_count=2,
                seed=11,
                starting_order_id=start_oid,
            )

        with test_db_connection.cursor() as cursor:
            cursor.execute(
                "SELECT run_id, status, exit_code, failure_stage, error_message "
                "FROM pipeline_runs WHERE batch_prefix = %s",
                (prefix,),
            )
            row = cursor.fetchone()
        assert row is not None
        failed_run_id = str(row[0])
        assert row[1] == "FAILED"
        assert row[2] == 1
        assert row[3] == "load_orders"
        assert "simulated order crash" in row[4]

        stages = list_stage_runs(test_db_connection, failed_run_id)
        assert [s["stage_name"] for s in stages] == [
            "generate",
            "load_customers",
            "sync_dimensions",
            "load_orders",
        ]
        assert stages[-1]["status"] == "FAILED"
        assert "simulated order crash" in stages[-1]["error_message"]
    finally:
        _cleanup_obs_run(test_db_connection, failed_run_id, prefix, start_oid, 2)


@pytest.mark.integration
def test_pipeline_records_dq_failure_in_observability(
    test_db_connection: psycopg.Connection,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _ensure_schema_and_seed(test_db_connection)
    run_id_hex = uuid.uuid4().hex[:8]
    prefix = f"TEST-OBS-DQ-{run_id_hex}"
    start_oid = 940000 + (int(run_id_hex[:4], 16) % 10000)
    dq_run_id: str | None = None

    bad_dq = {
        "null_violations": 0,
        "duplicate_order_items": 1,
        "orphan_fk_rows": 0,
        "ineligible_status_rows": 0,
        "eligible_item_count": 1,
        "matched_fact_count": 1,
        "eligible_amount": Decimal("100.00"),
        "matched_fact_amount": Decimal("100.00"),
        "reconciled": True,
    }
    monkeypatch.setattr(pipeline, "_run_quality_checks_stage", lambda: bad_dq)

    try:
        with pytest.raises(pipeline.PipelineStageError, match="quality_checks"):
            pipeline.run_pipeline(
                batch_prefix=prefix,
                output_dir=tmp_path,
                customers_count=2,
                orders_count=2,
                seed=12,
                starting_order_id=start_oid,
            )

        with test_db_connection.cursor() as cursor:
            cursor.execute(
                "SELECT run_id, status, failure_stage, error_message "
                "FROM pipeline_runs WHERE batch_prefix = %s",
                (prefix,),
            )
            row = cursor.fetchone()
        assert row is not None
        dq_run_id = str(row[0])
        assert row[1] == "FAILED"
        assert row[2] == "quality_checks"
        assert "duplicate_order_items=1" in row[3]
    finally:
        _cleanup_obs_run(test_db_connection, dq_run_id, prefix, start_oid, 2)
