from pathlib import Path

import pytest

from batch.customer_readers import read_customers_from_csv
from batch.customer_validators import validate_customer
from batch.generator import (
    REFERENCE_PRODUCTS,
    REFERENCE_STORE_IDS,
    main,
    write_synthetic_dataset,
)
from batch.order_readers import read_orders_from_json
from batch.order_validators import validate_order


@pytest.mark.unit
def test_write_synthetic_dataset_is_deterministic(tmp_path: Path) -> None:
    dir_a = tmp_path / "run_a"
    dir_b = tmp_path / "run_b"

    cust_a, ord_a = write_synthetic_dataset(
        dir_a, customers_count=6, orders_count=12, seed=123
    )
    cust_b, ord_b = write_synthetic_dataset(
        dir_b, customers_count=6, orders_count=12, seed=123
    )

    assert cust_a.read_text(encoding="utf-8") == cust_b.read_text(encoding="utf-8")
    assert ord_a.read_text(encoding="utf-8") == ord_b.read_text(encoding="utf-8")


@pytest.mark.unit
def test_write_synthetic_dataset_differs_across_seeds(tmp_path: Path) -> None:
    _, ord_a = write_synthetic_dataset(
        tmp_path / "seed_1", customers_count=5, orders_count=10, seed=1
    )
    _, ord_b = write_synthetic_dataset(
        tmp_path / "seed_2", customers_count=5, orders_count=10, seed=2
    )

    assert ord_a.read_text(encoding="utf-8") != ord_b.read_text(encoding="utf-8")


@pytest.mark.unit
def test_generated_valid_records_pass_existing_validators(tmp_path: Path) -> None:
    cust_path, ord_path = write_synthetic_dataset(
        tmp_path / "valid",
        customers_count=8,
        orders_count=15,
        seed=7,
        starting_order_id=5001,
        invalid_rate=0.0,
    )

    customers = read_customers_from_csv(cust_path)
    orders = read_orders_from_json(ord_path)

    assert len(customers) == 8
    assert len(orders) == 15
    assert all(validate_customer(c)["valid"] for c in customers)
    assert all(validate_order(o)["valid"] for o in orders)

    order_ids = [o["order_id"] for o in orders]
    assert order_ids == list(range(5001, 5016))

    valid_product_ids = {product_id for product_id, _ in REFERENCE_PRODUCTS}
    for order in orders:
        assert order["customer_id"] is None or 1 <= order["customer_id"] <= 8
        assert order["store_id"] in REFERENCE_STORE_IDS
        for item in order["items"]:
            assert item["product_id"] in valid_product_ids


@pytest.mark.unit
def test_generated_invalid_records_fail_validators(tmp_path: Path) -> None:
    cust_path, ord_path = write_synthetic_dataset(
        tmp_path / "invalid",
        customers_count=10,
        orders_count=10,
        seed=99,
        invalid_rate=1.0,
    )

    customers = read_customers_from_csv(cust_path)
    orders = read_orders_from_json(ord_path)

    assert all(not validate_customer(c)["valid"] for c in customers)
    assert all(not validate_order(o)["valid"] for o in orders)


@pytest.mark.unit
def test_write_synthetic_dataset_refuses_overwrite_by_default(tmp_path: Path) -> None:
    out_dir = tmp_path / "existing"
    write_synthetic_dataset(out_dir, customers_count=2, orders_count=2, seed=1)

    with pytest.raises(FileExistsError, match="Refusing to overwrite"):
        write_synthetic_dataset(out_dir, customers_count=2, orders_count=2, seed=2)

    # Explicit overwrite succeeds
    write_synthetic_dataset(
        out_dir, customers_count=3, orders_count=4, seed=2, overwrite=True
    )
    assert len(read_customers_from_csv(out_dir / "customers.csv")) == 3
    assert len(read_orders_from_json(out_dir / "orders.json")) == 4


@pytest.mark.unit
@pytest.mark.parametrize(
    "kwargs",
    [
        {"customers_count": -1, "orders_count": 0},
        {"customers_count": 1, "orders_count": -1},
        {"customers_count": 0, "orders_count": 1},
        {"customers_count": 1, "orders_count": 1, "invalid_rate": 1.5},
        {"customers_count": 1, "orders_count": 1, "starting_order_id": 0},
    ],
)
def test_write_synthetic_dataset_rejects_invalid_config(
    tmp_path: Path, kwargs: dict[str, object]
) -> None:
    with pytest.raises(ValueError):
        write_synthetic_dataset(tmp_path / "bad", **kwargs)  # type: ignore[arg-type]


@pytest.mark.unit
def test_generator_cli_returns_nonzero_on_overwrite_error(tmp_path: Path) -> None:
    out_dir = tmp_path / "cli_out"
    assert (
        main(["--output-dir", str(out_dir), "--customers", "2", "--orders", "2"]) == 0
    )
    assert (
        main(["--output-dir", str(out_dir), "--customers", "2", "--orders", "2"]) == 1
    )
    assert (
        main(
            [
                "--output-dir",
                str(out_dir),
                "--customers",
                "2",
                "--orders",
                "2",
                "--overwrite",
            ]
        )
        == 0
    )
