from decimal import Decimal

import pytest

from batch.customer_validators import normalize_email, validate_customer
from batch.order_validators import validate_order


@pytest.mark.unit
@pytest.mark.parametrize(
    ("name", "order", "expected_valid"),
    [
        (
            "valid_registered_order",
            {
                "order_id": 1001,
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
                "order_id": 1002,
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
                "order_id": 1003,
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
                "order_id": 1004,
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
                "order_id": 1005,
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
                "order_id": 1006,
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
                "order_id": 1007,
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
                "order_id": 1008,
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
                "order_id": 1009,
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
                "order_id": 1010,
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
    ("bad_order_id", "expected_error"),
    [
        (None, "order_id is missing"),
        (0, "order_id is invalid"),
        (-1, "order_id is invalid"),
        (True, "order_id is invalid"),
        (False, "order_id is invalid"),
        ("1001", "order_id is invalid"),
        ("1; DROP TABLE orders;--", "order_id is invalid"),
        (1.5, "order_id is invalid"),
    ],
)
def test_validate_order_rejects_missing_or_invalid_order_id(
    bad_order_id: object, expected_error: str
) -> None:
    order = {
        "order_id": bad_order_id,
        "customer_id": 1,
        "store_id": 1,
        "status": "COMPLETED",
        "order_total": 10.00,
        "items": [{"product_id": 1, "quantity": 1, "unit_price": 10.00}],
    }
    result = validate_order(order)
    assert result["valid"] is False
    assert expected_error in result["errors"]


@pytest.mark.unit
@pytest.mark.parametrize("bool_value", [True, False])
def test_validate_order_rejects_booleans_for_integer_fields(bool_value: bool) -> None:
    order = {
        "order_id": 1001,
        "customer_id": bool_value,
        "store_id": bool_value,
        "status": "COMPLETED",
        "order_total": 10.00,
        "items": [{"product_id": bool_value, "quantity": bool_value, "unit_price": 10}],
    }
    result = validate_order(order)
    assert result["valid"] is False
    assert "customer_id is invalid" in result["errors"]
    assert "store_id is invalid" in result["errors"]
    assert "item 1: product_id is invalid" in result["errors"]
    assert "item 1: quantity must be greater than zero" in result["errors"]


@pytest.mark.unit
@pytest.mark.parametrize("bad_total", ["abc", "NaN", "Infinity", True, False])
def test_validate_order_invalid_total_does_not_emit_spurious_mismatch(
    bad_total: object,
) -> None:
    order = {
        "order_id": 1001,
        "customer_id": 1,
        "store_id": 1,
        "status": "COMPLETED",
        "order_total": bad_total,
        "items": [{"product_id": 1, "quantity": 1, "unit_price": 10.00}],
    }
    result = validate_order(order)
    assert result["valid"] is False
    assert result["errors"] == ["order_total is invalid"]


@pytest.mark.unit
def test_validate_order_decimal_precision_exact_match() -> None:
    order = {
        "order_id": 1001,
        "customer_id": 1,
        "store_id": 1,
        "status": "COMPLETED",
        "order_total": Decimal("0.30"),
        "items": [{"product_id": 1, "quantity": 3, "unit_price": Decimal("0.10")}],
    }
    assert validate_order(order) == {"valid": True, "errors": []}


@pytest.mark.unit
@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        (None, None),
        ("", None),
        ("   ", None),
        ("  amal@example.com  ", "amal@example.com"),
        ("invalid-email", "invalid-email"),
    ],
)
def test_normalize_email(raw: str | None, expected: str | None) -> None:
    assert normalize_email(raw) == expected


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
            {"customer_name": "Walk-in", "email": None},
            True,
            [],
        ),
        (
            {"customer_name": "Blank Email", "email": "   "},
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
    customer: dict[str, str | None],
    expected_valid: bool,
    expected_errors: list[str],
) -> None:
    result = validate_customer(customer)
    assert result["valid"] is expected_valid
    assert result["errors"] == expected_errors
