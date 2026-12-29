from unittest.mock import MagicMock

import pytest

from batch import load_fact_sales


@pytest.mark.unit
def test_transform_sql_is_set_based_and_exists() -> None:
    sql = load_fact_sales.load_transform_sql()
    assert "INSERT INTO fact_sales" in sql
    assert "ON CONFLICT (order_item_id) DO NOTHING" in sql
    assert "JOIN dim_product" in sql
    assert "JOIN dim_store" in sql
    assert "JOIN dim_date" in sql
    assert "LEFT JOIN dim_customer" in sql
    assert "o.status = 'COMPLETED'" in sql


@pytest.mark.unit
def test_cli_returns_nonzero_on_loader_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        load_fact_sales,
        "load_fact_sales",
        MagicMock(side_effect=RuntimeError("boom")),
    )
    assert load_fact_sales.main(["--batch-id", "FACT-FAIL-1"]) == 1
