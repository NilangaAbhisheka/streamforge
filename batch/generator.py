"""Deterministic synthetic retail data generator for StreamForge.

Produces customer CSV and order JSON files matching the contracts consumed by
``batch.customer_readers`` and ``batch.order_readers`` using seeded reference
product and store identifiers from ``sql/seed.sql``.
"""

import argparse
import csv
import json
import random
import sys
from decimal import Decimal
from pathlib import Path
from typing import Any

from batch.logging_config import configure_logging, get_logger

logger = get_logger(__name__)

# Matches sql/seed.sql reference catalog
REFERENCE_PRODUCTS: tuple[tuple[int, Decimal], ...] = (
    (1, Decimal("450.00")),
    (4, Decimal("350.00")),
    (5, Decimal("2500.00")),
    (6, Decimal("600.00")),
)
REFERENCE_STORE_IDS: tuple[int, ...] = (1, 2, 3)
ORDER_STATUSES: tuple[str, ...] = ("PENDING", "COMPLETED", "CANCELLED", "REFUNDED")

_FIRST_NAMES: tuple[str, ...] = (
    "Amal",
    "Nimal",
    "Kasun",
    "Sarah",
    "Maya",
    "Kevin",
    "Rohan",
    "Dinithi",
    "Tharindu",
    "Ananya",
)
_LAST_NAMES: tuple[str, ...] = (
    "Perera",
    "Silva",
    "Fernando",
    "Jayasinghe",
    "Wickramasinghe",
    "Bandara",
    "Gunawardena",
    "Ratnayake",
)


def _validate_generation_params(
    customers_count: int,
    orders_count: int,
    invalid_rate: float,
    starting_order_id: int,
) -> None:
    if customers_count < 0:
        raise ValueError("customers_count must be >= 0")
    if orders_count < 0:
        raise ValueError("orders_count must be >= 0")
    if orders_count > 0 and customers_count == 0:
        raise ValueError("customers_count must be >= 1 when orders_count > 0")
    if not (0.0 <= invalid_rate <= 1.0):
        raise ValueError("invalid_rate must be between 0.0 and 1.0")
    if starting_order_id <= 0:
        raise ValueError("starting_order_id must be a positive integer")


def generate_customers(
    count: int,
    *,
    rng: random.Random,
    invalid_rate: float = 0.0,
) -> list[dict[str, str]]:
    """Generate deterministic customer records matching ``customers.csv``."""
    customers: list[dict[str, str]] = []
    for idx in range(1, count + 1):
        first = rng.choice(_FIRST_NAMES)
        last = rng.choice(_LAST_NAMES)
        name = f"{first} {last}"
        email = f"{first.lower()}.{last.lower()}.{idx}@example.com"

        if invalid_rate > 0.0 and rng.random() < invalid_rate:
            if rng.random() < 0.5:
                name = ""
            else:
                email = "invalid-email"

        customers.append({"customer_name": name, "email": email})
    return customers


def generate_orders(
    count: int,
    customer_ids: list[int],
    *,
    rng: random.Random,
    starting_order_id: int = 1001,
    invalid_rate: float = 0.0,
) -> list[dict[str, Any]]:
    """Generate deterministic order records matching ``orders.json``."""
    orders: list[dict[str, Any]] = []
    for offset in range(count):
        order_id = starting_order_id + offset
        customer_id: int | None
        if rng.random() < 0.2:
            customer_id = None
        else:
            customer_id = rng.choice(customer_ids)

        store_id = rng.choice(REFERENCE_STORE_IDS)
        status = rng.choice(ORDER_STATUSES)
        item_count = rng.randint(1, 3)

        items: list[dict[str, Any]] = []
        total = Decimal("0.00")
        for _ in range(item_count):
            product_id, unit_price = rng.choice(REFERENCE_PRODUCTS)
            quantity = rng.randint(1, 3)
            items.append(
                {
                    "product_id": product_id,
                    "quantity": quantity,
                    "unit_price": float(unit_price),
                }
            )
            total += unit_price * quantity

        if invalid_rate > 0.0 and rng.random() < invalid_rate:
            # Deliberate total mismatch for validation/quarantine testing.
            total += Decimal("100.00")

        orders.append(
            {
                "order_id": order_id,
                "customer_id": customer_id,
                "store_id": store_id,
                "status": status,
                "order_total": float(total),
                "items": items,
            }
        )
    return orders


def write_synthetic_dataset(
    output_dir: Path,
    *,
    customers_count: int = 5,
    orders_count: int = 10,
    seed: int = 42,
    starting_order_id: int = 1001,
    invalid_rate: float = 0.0,
    overwrite: bool = False,
) -> tuple[Path, Path]:
    """Generate and write ``customers.csv`` and ``orders.json`` deterministically."""
    _validate_generation_params(
        customers_count=customers_count,
        orders_count=orders_count,
        invalid_rate=invalid_rate,
        starting_order_id=starting_order_id,
    )

    customers_path = output_dir / "customers.csv"
    orders_path = output_dir / "orders.json"

    if not overwrite:
        for target in (customers_path, orders_path):
            if target.exists():
                raise FileExistsError(
                    f"Refusing to overwrite existing file: {target}. "
                    "Pass --overwrite to replace it."
                )

    rng = random.Random(seed)
    customers = generate_customers(
        customers_count,
        rng=rng,
        invalid_rate=invalid_rate,
    )
    customer_ids = list(range(1, customers_count + 1))
    orders = generate_orders(
        orders_count,
        customer_ids,
        rng=rng,
        starting_order_id=starting_order_id,
        invalid_rate=invalid_rate,
    )

    output_dir.mkdir(parents=True, exist_ok=True)

    with customers_path.open("w", newline="\n", encoding="utf-8") as csv_file:
        writer = csv.DictWriter(csv_file, fieldnames=["customer_name", "email"])
        writer.writeheader()
        writer.writerows(customers)

    with orders_path.open("w", newline="\n", encoding="utf-8") as json_file:
        json.dump(orders, json_file, indent=2)
        json_file.write("\n")

    logger.info(
        "synthetic_dataset_written output_dir=%s seed=%s customers=%s orders=%s "
        "invalid_rate=%.2f",
        output_dir,
        seed,
        customers_count,
        orders_count,
        invalid_rate,
    )
    return customers_path, orders_path


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Generate deterministic synthetic StreamForge retail datasets."
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=Path("data/generated"),
        help=(
            "Directory to write customers.csv and orders.json "
            "(default: data/generated)."
        ),
    )
    parser.add_argument(
        "--customers",
        type=int,
        default=5,
        help="Number of customer records to generate (default: 5).",
    )
    parser.add_argument(
        "--orders",
        type=int,
        default=10,
        help="Number of order records to generate (default: 10).",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=42,
        help="Random seed for reproducible generation (default: 42).",
    )
    parser.add_argument(
        "--starting-order-id",
        type=int,
        default=1001,
        help="First generated order_id (default: 1001).",
    )
    parser.add_argument(
        "--invalid-rate",
        type=float,
        default=0.0,
        help="Probability [0.0..1.0] of injecting deliberate validation defects.",
    )
    parser.add_argument(
        "--overwrite",
        action="store_true",
        help="Allow overwriting existing customers.csv and orders.json files.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    configure_logging()
    args = build_parser().parse_args(argv)
    try:
        write_synthetic_dataset(
            args.output_dir,
            customers_count=args.customers,
            orders_count=args.orders,
            seed=args.seed,
            starting_order_id=args.starting_order_id,
            invalid_rate=args.invalid_rate,
            overwrite=args.overwrite,
        )
    except (FileExistsError, OSError, ValueError) as exc:
        logger.error("synthetic_generation_failed error=%s", exc)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
