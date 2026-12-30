from decimal import Decimal
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pytest

from batch import pipeline


def _passing_dq() -> dict[str, Any]:
    return {
        "null_violations": 0,
        "duplicate_order_items": 0,
        "orphan_fk_rows": 0,
        "ineligible_status_rows": 0,
        "eligible_item_count": 3,
        "matched_fact_count": 3,
        "eligible_amount": Decimal("600.00"),
        "matched_fact_amount": Decimal("600.00"),
        "reconciled": True,
        "zero_item_order_ids": [],
        "status_summary": {},
    }


def _patch_happy_path(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    calls: list[tuple[str, Any]],
) -> tuple[Path, Path]:
    cust_path = tmp_path / "customers.csv"
    ord_path = tmp_path / "orders.json"

    def fake_write(output_dir: Path, **kwargs: Any) -> tuple[Path, Path]:
        calls.append(("generate", (output_dir, kwargs)))
        return cust_path, ord_path

    def fake_read_customers(path: Path) -> list[dict[str, str]]:
        calls.append(("read_customers", path))
        return [{"customer_name": "A"}]

    def fake_sync_dimensions() -> list[dict[str, Any]]:
        calls.append(("sync_dimensions", None))
        return [
            {
                "dimension": "customer",
                "examined": 1,
                "inserted": 1,
                "updated": 0,
                "unchanged": 0,
            }
        ]

    def fake_read_orders(path: Path) -> list[dict[str, Any]]:
        calls.append(("read_orders", path))
        return [{"order_id": 1}]

    def fake_load_fact_sales(bid: str) -> dict[str, Any]:
        calls.append(("load_fact_sales", bid))
        return {
            "batch_id": bid,
            "rows_inserted": 3,
            "quarantined_orders": 0,
            "zero_item_completed_orders": 0,
            "reconciled": True,
        }

    def fake_dq() -> dict[str, Any]:
        calls.append(("quality_checks", None))
        return _passing_dq()

    monkeypatch.setattr(pipeline, "write_synthetic_dataset", fake_write)
    monkeypatch.setattr(pipeline, "read_customers_from_csv", fake_read_customers)
    monkeypatch.setattr(
        pipeline,
        "load_customers",
        lambda rows, bid: calls.append(("load_customers", bid)),
    )
    monkeypatch.setattr(pipeline, "_sync_dimensions_stage", fake_sync_dimensions)
    monkeypatch.setattr(pipeline, "read_orders_from_json", fake_read_orders)
    monkeypatch.setattr(
        pipeline,
        "load_orders",
        lambda rows, bid: calls.append(("load_orders", bid)),
    )
    monkeypatch.setattr(pipeline, "load_fact_sales", fake_load_fact_sales)
    monkeypatch.setattr(pipeline, "_run_quality_checks_stage", fake_dq)
    return cust_path, ord_path


@pytest.mark.unit
def test_pipeline_runs_stages_in_order_and_propagates_paths_and_batch_ids(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    calls: list[tuple[str, Any]] = []
    cust_path, ord_path = _patch_happy_path(monkeypatch, tmp_path, calls)

    exit_code = pipeline.main(
        [
            "--batch-prefix",
            "UNIT-RUN",
            "--output-dir",
            str(tmp_path),
            "--seed",
            "7",
            "--customers",
            "4",
            "--orders",
            "8",
        ]
    )

    assert exit_code == 0
    assert [c[0] for c in calls] == [
        "generate",
        "read_customers",
        "load_customers",
        "sync_dimensions",
        "read_orders",
        "load_orders",
        "load_fact_sales",
        "quality_checks",
    ]
    assert calls[1][1] == cust_path
    assert calls[2][1] == "UNIT-RUN-customers"
    assert calls[4][1] == ord_path
    assert calls[5][1] == "UNIT-RUN-orders"
    assert calls[6][1] == "UNIT-RUN-fact-sales"
    out = capsys.readouterr().out
    assert "StreamForge pipeline completed: batch_prefix=UNIT-RUN" in out
    assert "quality_checks: PASSED" in out


@pytest.mark.unit
@pytest.mark.parametrize(
    ("target_attr", "expected_stage"),
    [
        ("write_synthetic_dataset", "generate"),
        ("load_customers", "load_customers"),
        ("_sync_dimensions_stage", "sync_dimensions"),
        ("load_orders", "load_orders"),
        ("load_fact_sales", "load_fact_sales"),
    ],
)
def test_pipeline_stops_subsequent_stages_on_failure(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    target_attr: str,
    expected_stage: str,
) -> None:
    calls: list[tuple[str, Any]] = []
    _patch_happy_path(monkeypatch, tmp_path, calls)
    monkeypatch.setattr(
        pipeline,
        target_attr,
        MagicMock(side_effect=RuntimeError("boom")),
    )

    exit_code = pipeline.main(["--batch-prefix", "FAIL-RUN"])
    assert exit_code == 1
    assert expected_stage in capsys.readouterr().err
    assert all(stage != "quality_checks" for stage, _ in calls)


@pytest.mark.unit
def test_pipeline_returns_nonzero_when_quality_checks_fail(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    calls: list[tuple[str, Any]] = []
    _patch_happy_path(monkeypatch, tmp_path, calls)
    bad_dq = _passing_dq()
    bad_dq["reconciled"] = False
    bad_dq["matched_fact_count"] = 2
    monkeypatch.setattr(pipeline, "_run_quality_checks_stage", lambda: bad_dq)

    exit_code = pipeline.main(["--batch-prefix", "DQ-FAIL"])
    assert exit_code == 1
    err = capsys.readouterr().err
    assert "quality_checks" in err
    assert "reconciliation mismatch" in err


@pytest.mark.unit
def test_pipeline_rejects_empty_batch_prefix(
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert pipeline.main(["--batch-prefix", "   "]) == 2
    assert "must not be empty" in capsys.readouterr().err


@pytest.mark.unit
def test_pipeline_help_describes_stages_and_options(
    capsys: pytest.CaptureFixture[str],
) -> None:
    with pytest.raises(SystemExit) as exc_info:
        pipeline.main(["--help"])
    assert exc_info.value.code == 0
    help_text = capsys.readouterr().out
    assert "--batch-prefix" in help_text
    assert "--seed" in help_text
    assert "generate synthetic data" in help_text
    assert "quality and reconciliation" in help_text
