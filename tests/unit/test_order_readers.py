from pathlib import Path

import pytest

from batch.order_readers import read_orders_from_json

JSON_FILE_PATH = Path(__file__).resolve().parents[2] / "data" / "raw" / "orders.json"


@pytest.mark.unit
def test_read_orders_from_json_sample_file() -> None:
    orders = read_orders_from_json(JSON_FILE_PATH)

    assert len(orders) == 5
    assert orders[0]["order_id"] == 1001
    assert orders[1]["customer_id"] is None
    assert len(orders[2]["items"]) == 2
    assert orders[3]["order_total"] == 1000.00
    assert orders[4]["items"][0]["product_id"] == 99999
