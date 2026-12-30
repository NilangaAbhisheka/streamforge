from decimal import Decimal, InvalidOperation

VALID_ORDER_STATUSES = {
    "PENDING",
    "COMPLETED",
    "CANCELLED",
    "REFUNDED",
}


def _is_positive_int(value: object) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value > 0


def _parse_decimal(value: object) -> Decimal | None:
    if isinstance(value, bool):
        return None
    try:
        parsed = Decimal(str(value))
    except (InvalidOperation, ValueError, TypeError):
        return None
    if not parsed.is_finite():
        return None
    return parsed


def validate_order(order):
    errors = []

    order_id = order.get("order_id")
    customer_id = order.get("customer_id")
    store_id = order.get("store_id")
    status = order.get("status")
    order_total = order.get("order_total")
    items = order.get("items")

    # Order ID is required and must be a positive integer (excluding booleans).
    if order_id is None:
        errors.append("order_id is missing")
    elif not _is_positive_int(order_id):
        errors.append("order_id is invalid")

    # Customer ID is optional because walk-in customers are allowed.
    if customer_id is not None and not _is_positive_int(customer_id):
        errors.append("customer_id is invalid")

    # Store is required.
    if store_id is None:
        errors.append("store_id is missing")
    elif not _is_positive_int(store_id):
        errors.append("store_id is invalid")

    # Status is required and must be one of the supported values.
    if not status:
        errors.append("status is missing")
    elif status not in VALID_ORDER_STATUSES:
        errors.append(f"invalid order status: {status}")

    # Order total is required and cannot be negative.
    parsed_order_total: Decimal | None = None
    if order_total is None:
        errors.append("order_total is missing")
    else:
        parsed_order_total = _parse_decimal(order_total)
        if parsed_order_total is None:
            errors.append("order_total is invalid")
        elif parsed_order_total < 0:
            errors.append("order_total cannot be negative")

    # An order must contain at least one item.
    if not items:
        errors.append("order must contain at least one item")
    elif not isinstance(items, list):
        errors.append("items must be a list")
    else:
        for index, item in enumerate(items, start=1):
            if not isinstance(item, dict):
                errors.append(f"item {index}: item must be an object")
                continue
            item_errors = validate_order_item(item)

            for error in item_errors:
                errors.append(f"item {index}: {error}")

    # Validate the relationship between the order total
    # and its items only when the required data is valid.
    if (
        parsed_order_total is not None
        and isinstance(items, list)
        and items
        and all(isinstance(item, dict) for item in items)
    ):
        item_validation_errors = []

        for item in items:
            item_validation_errors.extend(validate_order_item(item))

        if not item_validation_errors:
            calculated_total = Decimal("0.00")

            for item in items:
                quantity = item["quantity"]
                unit_price = _parse_decimal(item["unit_price"])
                assert unit_price is not None
                calculated_total += Decimal(quantity) * unit_price

            if parsed_order_total != calculated_total:
                errors.append("order_total does not match calculated item total")

    return {
        "valid": len(errors) == 0,
        "errors": errors,
    }


def validate_order_item(item):
    errors = []

    product_id = item.get("product_id")
    quantity = item.get("quantity")
    unit_price = item.get("unit_price")

    # Product ID is required.
    if product_id is None:
        errors.append("product_id is missing")
    elif not _is_positive_int(product_id):
        errors.append("product_id is invalid")

    # Quantity must be a positive integer.
    if quantity is None:
        errors.append("quantity is missing")
    elif not _is_positive_int(quantity):
        errors.append("quantity must be greater than zero")

    # Unit price must be positive.
    if unit_price is None:
        errors.append("unit_price is missing")
    else:
        parsed_unit_price = _parse_decimal(unit_price)
        if parsed_unit_price is None:
            errors.append("unit_price is invalid")
        elif parsed_unit_price <= 0:
            errors.append("unit_price must be greater than zero")

    return errors
