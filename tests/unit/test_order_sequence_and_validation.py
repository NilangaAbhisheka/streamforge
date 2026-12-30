from typing import Any
from unittest.mock import MagicMock

import pytest

from batch import load_orders
from batch.order_validators import validate_order


@pytest.mark.unit
@pytest.mark.parametrize("empty_items", [[], None])
def test_validate_order_rejects_empty_items(empty_items: object) -> None:
    order = {
        "order_id": 2001,
        "customer_id": 1,
        "store_id": 1,
        "status": "COMPLETED",
        "order_total": 100.00,
        "items": empty_items,
    }
    result = validate_order(order)
    assert result["valid"] is False
    assert "order must contain at least one item" in result["errors"]


@pytest.mark.unit
@pytest.mark.parametrize("bad_items", ["invalid", {"product_id": 1}, 42])
def test_validate_order_rejects_non_list_items(bad_items: object) -> None:
    order = {
        "order_id": 2002,
        "customer_id": 1,
        "store_id": 1,
        "status": "COMPLETED",
        "order_total": 100.00,
        "items": bad_items,
    }
    result = validate_order(order)
    assert result["valid"] is False
    assert "items must be a list" in result["errors"]


@pytest.mark.unit
@pytest.mark.parametrize("bad_entry", ["bad", 123, None, ["nested"]])
def test_validate_order_rejects_non_object_item_entry(bad_entry: object) -> None:
    order = {
        "order_id": 2003,
        "customer_id": 1,
        "store_id": 1,
        "status": "COMPLETED",
        "order_total": 100.00,
        "items": [bad_entry],
    }
    result = validate_order(order)
    assert result["valid"] is False
    assert "item 1: item must be an object" in result["errors"]


@pytest.mark.unit
def test_sync_order_id_sequence_leaves_empty_table_untouched() -> None:
    cursor = MagicMock()
    cursor.fetchone.side_effect = [
        ("public", "orders_order_id_seq", "public.orders_order_id_seq"),
        (0,),
        (1, False),
    ]
    conn = MagicMock()
    conn.cursor.return_value.__enter__.return_value = cursor

    result = load_orders.sync_order_id_sequence(conn)

    assert result["advanced"] is False
    assert result["max_order_id"] == 0
    assert result["previous_last_value"] == 1
    assert result["previous_is_called"] is False
    assert result["new_last_value"] == 1
    executed_sql = [str(call.args[0]) for call in cursor.execute.call_args_list]
    assert not any("setval" in stmt for stmt in executed_sql)


@pytest.mark.unit
def test_sync_order_id_sequence_never_moves_backwards() -> None:
    cursor = MagicMock()
    cursor.fetchone.side_effect = [
        ("public", "orders_order_id_seq", "public.orders_order_id_seq"),
        (500,),
        (1000, True),
    ]
    conn = MagicMock()
    conn.cursor.return_value.__enter__.return_value = cursor

    result = load_orders.sync_order_id_sequence(conn)

    assert result["advanced"] is False
    assert result["new_last_value"] == 1000
    executed_sql = [str(call.args[0]) for call in cursor.execute.call_args_list]
    assert not any("setval" in stmt for stmt in executed_sql)


@pytest.mark.unit
def test_load_orders_skips_sequence_sync_when_no_orders_inserted(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = MagicMock()
    monkeypatch.setattr(load_orders, "get_connection", lambda: conn)
    monkeypatch.setattr(load_orders, "batch_already_completed", lambda *a, **k: False)
    monkeypatch.setattr(load_orders, "start_batch", lambda *a, **k: None)
    monkeypatch.setattr(load_orders, "complete_batch", lambda *a, **k: None)
    monkeypatch.setattr(load_orders, "process_order", lambda *a, **k: "QUARANTINED")
    sync_spy = MagicMock()
    monkeypatch.setattr(load_orders, "sync_order_id_sequence", sync_spy)

    orders: list[dict[str, Any]] = [
        {
            "order_id": 2004,
            "customer_id": None,
            "store_id": 1,
            "status": "COMPLETED",
            "order_total": 0.0,
            "items": [],
        }
    ]
    load_orders.load_orders(orders, "BATCH-NO-INSERTS")

    sync_spy.assert_not_called()
