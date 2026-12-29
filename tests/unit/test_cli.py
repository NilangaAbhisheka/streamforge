from pathlib import Path
from unittest.mock import MagicMock

import pytest

from batch import load_customers, load_fact_sales, load_orders


@pytest.mark.unit
def test_customer_cli_invokes_loader(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    csv_path = tmp_path / "customers.csv"
    csv_path.write_text(
        "customer_name,email\nAmal Perera,amal@example.com\n", encoding="utf-8"
    )
    mock_load = MagicMock()
    monkeypatch.setattr(load_customers, "load_customers", mock_load)

    exit_code = load_customers.main(
        ["--input", str(csv_path), "--batch-id", "CUST-CLI-1"]
    )

    assert exit_code == 0
    mock_load.assert_called_once()
    rows, batch_id = mock_load.call_args.args
    assert batch_id == "CUST-CLI-1"
    assert rows == [{"customer_name": "Amal Perera", "email": "amal@example.com"}]


@pytest.mark.unit
def test_order_cli_invokes_loader(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    json_path = tmp_path / "orders.json"
    json_path.write_text(
        '[{"order_id": 1001, "customer_id": 1, "store_id": 1, '
        '"status": "COMPLETED", "order_total": 450.0, '
        '"items": [{"product_id": 1, "quantity": 1, "unit_price": 450.0}]}]',
        encoding="utf-8",
    )
    mock_load = MagicMock()
    monkeypatch.setattr(load_orders, "load_orders", mock_load)

    exit_code = load_orders.main(["--input", str(json_path), "--batch-id", "ORD-CLI-1"])

    assert exit_code == 0
    mock_load.assert_called_once()
    orders, batch_id = mock_load.call_args.args
    assert batch_id == "ORD-CLI-1"
    assert len(orders) == 1
    assert orders[0]["order_id"] == 1001


@pytest.mark.unit
def test_fact_sales_cli_invokes_loader(monkeypatch: pytest.MonkeyPatch) -> None:
    mock_load = MagicMock()
    monkeypatch.setattr(load_fact_sales, "load_fact_sales", mock_load)

    exit_code = load_fact_sales.main(["--batch-id", "FACT-CLI-1"])

    assert exit_code == 0
    mock_load.assert_called_once_with("FACT-CLI-1")


@pytest.mark.unit
@pytest.mark.parametrize(
    ("module", "args"),
    [
        (load_customers, ["--batch-id", "   "]),
        (load_customers, ["--batch-id", "B-1", "--input", "does-not-exist.csv"]),
        (load_orders, ["--batch-id", "   "]),
        (load_orders, ["--batch-id", "B-1", "--input", "does-not-exist.json"]),
        (load_fact_sales, ["--batch-id", "   "]),
    ],
)
def test_loader_clis_reject_invalid_args_without_db_connection(
    module: object, args: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    mock_conn = MagicMock(side_effect=AssertionError("DB must not be called"))
    monkeypatch.setattr(module, "get_connection", mock_conn)

    assert module.main(args) == 2  # type: ignore[attr-defined]
    mock_conn.assert_not_called()


@pytest.mark.unit
@pytest.mark.parametrize("module", [load_customers, load_orders, load_fact_sales])
def test_loader_clis_require_batch_id(module: object) -> None:
    with pytest.raises(SystemExit) as exc_info:
        module.main([])  # type: ignore[attr-defined]
    assert exc_info.value.code == 2
