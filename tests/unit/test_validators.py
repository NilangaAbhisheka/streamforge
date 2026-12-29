import pytest

from batch.customer_validators import validate_customer
from batch.order_validators import validate_order


@pytest.mark.unit
@pytest.mark.parametrize(
    ("name", "order", "expected_valid"),
    [
        (
            "valid_registered_order",
            {
                "customer_id": 1,
                "store_id": 1,
                "status": "COMPLETED",
                "order_total": 900.00,
                "items": [{"product_id": 1, "quantity": 2, "unit_price": 450.00}],
            },
            True,
        ),
        (
            "valid_walk_in_order",
            {
                "customer_id": None,
                "store_id": 1,
                "status": "COMPLETED",
                "order_total": 450.00,
                "items": [{"product_id": 1, "quantity": 1, "unit_price": 450.00}],
            },
            True,
        ),
        (
            "invalid_quantity",
            {
                "customer_id": 1,
                "store_id": 1,
                "status": "COMPLETED",
                "order_total": 900.00,
                "items": [{"product_id": 1, "quantity": -2, "unit_price": 450.00}],
            },
            False,
        ),
        (
            "invalid_order_total",
            {
                "customer_id": 1,
                "store_id": 1,
                "status": "COMPLETED",
                "order_total": 1000.00,
                "items": [{"product_id": 1, "quantity": 2, "unit_price": 450.00}],
            },
            False,
        ),
        (
            "invalid_status",
            {
                "customer_id": 1,
                "store_id": 1,
                "status": "UNKNOWN",
                "order_total": 450.00,
                "items": [{"product_id": 1, "quantity": 1, "unit_price": 450.00}],
            },
            False,
        ),
        (
            "multiple_invalid_items",
            {
                "customer_id": 1,
                "store_id": 1,
                "status": "COMPLETED",
                "order_total": 900.00,
                "items": [
                    {"product_id": 1, "quantity": -2, "unit_price": 450.00},
                    {"product_id": 99999, "quantity": 0, "unit_price": -100.00},
                ],
            },
            False,
        ),
        (
            "missing_items",
            {
                "customer_id": 1,
                "store_id": 1,
                "status": "COMPLETED",
                "order_total": 0.00,
                "items": [],
            },
            False,
        ),
        (
            "zero_order_total",
            {
                "customer_id": None,
                "store_id": 1,
                "status": "COMPLETED",
                "order_total": 0.00,
                "items": [{"product_id": 1, "quantity": 1, "unit_price": 450.00}],
            },
            False,
        ),
        (
            "invalid_customer_id",
            {
                "customer_id": -10,
                "store_id": 1,
                "status": "COMPLETED",
                "order_total": 450.00,
                "items": [{"product_id": 1, "quantity": 1, "unit_price": 450.00}],
            },
            False,
        ),
        (
            "missing_item_fields",
            {
                "customer_id": 1,
                "store_id": 1,
                "status": "COMPLETED",
                "order_total": 450.00,
                "items": [{}],
            },
            False,
        ),
    ],
)
def test_validate_order(
    name: str, order: dict[str, object], expected_valid: bool
) -> None:
    result = validate_order(order)
    assert result["valid"] is expected_valid, f"{name}: {result['errors']}"


@pytest.mark.unit
@pytest.mark.parametrize(
    ("customer", "expected_valid", "expected_errors"),
    [
        (
            {"customer_name": "Amal Perera", "email": "amal@example.com"},
            True,
            [],
        ),
        (
            {"customer_name": "", "email": "test@example.com"},
            False,
            ["customer_name is missing"],
        ),
        (
            {"customer_name": "Sarah Fernando", "email": "not-an-email"},
            False,
            ["email is malformed"],
        ),
        (
            {"customer_name": "", "email": "not-an-email"},
            False,
            ["customer_name is missing", "email is malformed"],
        ),
    ],
)
def test_validate_customer(
    customer: dict[str, str],
    expected_valid: bool,
    expected_errors: list[str],
) -> None:
    result = validate_customer(customer)
    assert result["valid"] is expected_valid
    assert result["errors"] == expected_errors
