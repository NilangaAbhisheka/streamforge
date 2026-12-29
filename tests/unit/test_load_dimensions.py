from datetime import date
from unittest.mock import MagicMock

import pytest

from batch import load_dimensions
from batch.load_dimensions import (
    _summarize,
    main,
    sync_dim_date,
)


def _mock_conn(fetchone_value=None, fetchall_value=None, rowcount: int = 0):
    cursor = MagicMock()
    cursor.fetchone.return_value = fetchone_value
    cursor.fetchall.return_value = fetchall_value if fetchall_value is not None else []
    cursor.rowcount = rowcount
    cursor_cm = MagicMock()
    cursor_cm.__enter__.return_value = cursor
    cursor_cm.__exit__.return_value = False
    conn = MagicMock()
    conn.cursor.return_value = cursor_cm
    return conn, cursor


@pytest.mark.unit
def test_summarize_computes_unchanged_safely() -> None:
    assert _summarize("customer", examined=5, inserted=2, updated=1) == {
        "dimension": "customer",
        "examined": 5,
        "inserted": 2,
        "updated": 1,
        "unchanged": 2,
    }


@pytest.mark.unit
def test_sync_dim_date_rejects_partial_or_reversed_range() -> None:
    conn, _ = _mock_conn()
    with pytest.raises(ValueError, match="together"):
        sync_dim_date(conn, start_date=date(2025, 1, 1))
    with pytest.raises(ValueError, match="on or after"):
        sync_dim_date(
            conn,
            start_date=date(2025, 2, 1),
            end_date=date(2025, 1, 1),
        )


@pytest.mark.unit
def test_sync_dim_date_range_uses_inclusive_day_count() -> None:
    conn, cursor = _mock_conn(rowcount=3)
    summary = sync_dim_date(
        conn, start_date=date(2026, 1, 1), end_date=date(2026, 1, 3)
    )
    assert summary == {
        "dimension": "date",
        "examined": 3,
        "inserted": 3,
        "updated": 0,
        "unchanged": 0,
    }
    sql, params = cursor.execute.call_args.args
    assert "generate_series" in sql
    assert "ON CONFLICT (date_key) DO NOTHING" in sql
    assert params == (date(2026, 1, 1), date(2026, 1, 3))


@pytest.mark.unit
def test_load_dimensions_rejects_invalid_dimension() -> None:
    conn, _ = _mock_conn()
    with pytest.raises(ValueError, match="Unsupported dimension"):
        load_dimensions.load_dimensions(conn, dimension="unknown")


@pytest.mark.unit
def test_load_dimensions_rolls_back_on_error() -> None:
    conn, _ = _mock_conn()
    with pytest.raises(RuntimeError, match="boom"):
        orig = load_dimensions.sync_dim_store
        load_dimensions.sync_dim_store = MagicMock(side_effect=RuntimeError("boom"))
        try:
            load_dimensions.load_dimensions(conn, dimension="store")
        finally:
            load_dimensions.sync_dim_store = orig
    conn.rollback.assert_called_once()
    conn.commit.assert_not_called()


@pytest.mark.unit
@pytest.mark.parametrize(
    "args",
    [
        ["--start-date", "2026-01-01"],
        ["--start-date", "2026-02-01", "--end-date", "2026-01-01"],
        [
            "--dimension",
            "customer",
            "--start-date",
            "2026-01-01",
            "--end-date",
            "2026-01-02",
        ],
    ],
)
def test_cli_rejects_invalid_args_without_db_connection(
    args: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    mock_conn = MagicMock(side_effect=AssertionError("DB must not be called"))
    monkeypatch.setattr(load_dimensions, "get_connection", mock_conn)

    assert main(args) == 2
    mock_conn.assert_not_called()


@pytest.mark.unit
def test_cli_invokes_load_dimensions_and_closes_connection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake_conn = MagicMock()
    monkeypatch.setattr(load_dimensions, "get_connection", lambda: fake_conn)
    mock_load = MagicMock(return_value=[])
    monkeypatch.setattr(load_dimensions, "load_dimensions", mock_load)

    assert (
        main(
            [
                "--dimension",
                "date",
                "--start-date",
                "2026-01-01",
                "--end-date",
                "2026-01-05",
            ]
        )
        == 0
    )
    mock_load.assert_called_once_with(
        fake_conn,
        dimension="date",
        start_date=date(2026, 1, 1),
        end_date=date(2026, 1, 5),
    )
    fake_conn.close.assert_called_once()
