from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pytest

from batch import observability_repo, pipeline


def _make_clock() -> Any:
    ticks = iter(
        [0.0, 0.1, 0.2, 0.5, 0.6, 0.9, 1.0, 1.4, 1.5, 1.8, 1.9, 2.2, 2.3, 2.5, 3.0]
    )
    return lambda: next(ticks)


@pytest.mark.unit
def test_finish_stage_run_rejects_started_or_unknown_status() -> None:
    conn = MagicMock()
    with pytest.raises(ValueError, match="Invalid terminal stage status"):
        observability_repo.finish_stage_run(conn, 1, "STARTED", 10)
    with pytest.raises(ValueError, match="Invalid terminal stage status"):
        observability_repo.finish_stage_run(conn, 1, "UNKNOWN", 10)


@pytest.mark.unit
def test_list_pipeline_runs_rejects_non_positive_limit() -> None:
    conn = MagicMock()
    with pytest.raises(ValueError, match="positive integer"):
        observability_repo.list_pipeline_runs(conn, limit=0)


@pytest.mark.unit
def test_pipeline_observability_failure_never_masks_pipeline_failure(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    monkeypatch.setattr(
        pipeline,
        "get_connection",
        MagicMock(side_effect=RuntimeError("obs db down")),
    )
    monkeypatch.setattr(
        pipeline,
        "write_synthetic_dataset",
        MagicMock(side_effect=RuntimeError("generator boom")),
    )

    with pytest.raises(pipeline.PipelineStageError, match="generate"):
        pipeline.run_pipeline(
            batch_prefix="OBS-FAIL",
            output_dir=tmp_path,
            monotonic_fn=_make_clock(),
            now_fn=lambda: datetime(2026, 12, 31, 6, 0, tzinfo=UTC),
        )


@pytest.mark.unit
def test_pipeline_records_monotonic_duration_on_success(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    cust_path = tmp_path / "customers.csv"
    ord_path = tmp_path / "orders.json"
    monkeypatch.setattr(
        pipeline,
        "write_synthetic_dataset",
        lambda *a, **k: (cust_path, ord_path),
    )
    monkeypatch.setattr(
        pipeline, "read_customers_from_csv", lambda p: [{"customer_name": "A"}]
    )
    monkeypatch.setattr(pipeline, "load_customers", lambda rows, bid: None)
    monkeypatch.setattr(
        pipeline,
        "_sync_dimensions_stage",
        lambda: [
            {"dimension": "customer", "inserted": 1, "updated": 0, "unchanged": 0}
        ],
    )
    monkeypatch.setattr(pipeline, "read_orders_from_json", lambda p: [{"order_id": 1}])
    monkeypatch.setattr(pipeline, "load_orders", lambda rows, bid: None)
    monkeypatch.setattr(
        pipeline,
        "load_fact_sales",
        lambda bid: {
            "batch_id": bid,
            "received_orders": 1,
            "rows_inserted": 1,
            "quarantined_orders": 0,
            "zero_item_completed_orders": 0,
            "reconciled": True,
        },
    )
    monkeypatch.setattr(
        pipeline,
        "_run_quality_checks_stage",
        lambda: {
            "null_violations": 0,
            "duplicate_order_items": 0,
            "orphan_fk_rows": 0,
            "ineligible_status_rows": 0,
            "eligible_item_count": 1,
            "matched_fact_count": 1,
            "eligible_amount": Decimal("100.00"),
            "matched_fact_amount": Decimal("100.00"),
            "reconciled": True,
        },
    )

    clock_values = iter([10.0, 10.1, 10.2, 10.3, 10.4, 10.5, 10.6, 11.25])
    summary = pipeline.run_pipeline(
        batch_prefix="OBS-CLOCK",
        output_dir=tmp_path,
        record_observability=False,
        monotonic_fn=lambda: next(clock_values),
    )

    assert summary["quality_checks_passed"] is True
    assert summary["duration_ms"] == 1250
