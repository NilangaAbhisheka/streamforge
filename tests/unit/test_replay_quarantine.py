from pathlib import Path
from unittest.mock import MagicMock

import pytest

from batch import replay_quarantine
from batch.replay_quarantine import (
    ignore_quarantine_record,
    main,
    replay_quarantine_record,
)


def _pending_order_record(order_total: float = 900.0) -> dict[str, object]:
    return {
        "quarantine_id": 7,
        "source": "order_batch",
        "source_record_id": "1004",
        "raw_record": {
            "order_id": 1004,
            "customer_id": 1,
            "store_id": 1,
            "status": "COMPLETED",
            "order_total": order_total,
            "items": [{"product_id": 1, "quantity": 2, "unit_price": 450.0}],
        },
        "failure_reason": "order_total does not match calculated item total",
        "failure_type": "VALIDATION_ERROR",
        "batch_id": "ORDER-BATCH-001",
        "status": "PENDING",
    }


@pytest.mark.unit
def test_replay_rejects_unsupported_source(monkeypatch: pytest.MonkeyPatch) -> None:
    conn = MagicMock()
    monkeypatch.setattr(
        replay_quarantine,
        "get_quarantine_record",
        lambda *_a, **_kw: {
            "quarantine_id": 1,
            "source": "fact_sales_batch",
            "status": "PENDING",
            "raw_record": {},
        },
    )

    with pytest.raises(ValueError, match="not supported"):
        replay_quarantine_record(conn, 1)
    conn.rollback.assert_called_once()


@pytest.mark.unit
def test_replay_skips_already_resolved_record(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = MagicMock()
    monkeypatch.setattr(
        replay_quarantine,
        "get_quarantine_record",
        lambda *_a, **_kw: {
            "quarantine_id": 5,
            "source": "order_batch",
            "status": "RESOLVED",
            "raw_record": {},
        },
    )

    result = replay_quarantine_record(conn, 5)
    assert result["outcome"] == "SKIPPED_NOT_PENDING"
    conn.commit.assert_not_called()


@pytest.mark.unit
def test_replay_dry_run_validates_without_writing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = MagicMock()
    monkeypatch.setattr(
        replay_quarantine,
        "get_quarantine_record",
        lambda *_a, **_kw: _pending_order_record(order_total=900.0),
    )

    result = replay_quarantine_record(conn, 7, dry_run=True)
    assert result["outcome"] == "DRY_RUN_VALID"
    conn.commit.assert_not_called()


@pytest.mark.unit
def test_replay_returns_invalid_for_bad_payload(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = MagicMock()
    monkeypatch.setattr(
        replay_quarantine,
        "get_quarantine_record",
        lambda *_a, **_kw: _pending_order_record(order_total=1000.0),
    )

    result = replay_quarantine_record(conn, 7)
    assert result["outcome"] == "INVALID"
    assert "order_total does not match calculated item total" in result["errors"]
    conn.commit.assert_not_called()
    conn.rollback.assert_called_once()


@pytest.mark.unit
def test_ignore_skips_non_pending(monkeypatch: pytest.MonkeyPatch) -> None:
    conn = MagicMock()
    monkeypatch.setattr(
        replay_quarantine,
        "get_quarantine_record",
        lambda *_a, **_kw: {"quarantine_id": 9, "status": "IGNORED"},
    )

    assert ignore_quarantine_record(conn, 9) is False
    conn.commit.assert_not_called()


@pytest.mark.unit
@pytest.mark.parametrize(
    "args",
    [
        ["--list", "--limit", "0"],
        ["--ignore", "0"],
        ["--replay", "0"],
        ["--list", "--payload", "some.json"],
        ["--replay", "1", "--payload", "does-not-exist.json"],
    ],
)
def test_replay_cli_rejects_invalid_args_without_db_connection(
    args: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    mock_conn = MagicMock(side_effect=AssertionError("DB must not be called"))
    monkeypatch.setattr(replay_quarantine, "get_connection", mock_conn)

    assert main(args) == 2
    mock_conn.assert_not_called()


@pytest.mark.unit
def test_replay_cli_rejects_non_object_payload(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    payload = tmp_path / "array.json"
    payload.write_text("[1, 2, 3]", encoding="utf-8")
    mock_conn = MagicMock(side_effect=AssertionError("DB must not be called"))
    monkeypatch.setattr(replay_quarantine, "get_connection", mock_conn)

    assert main(["--replay", "1", "--payload", str(payload)]) == 2
    mock_conn.assert_not_called()
