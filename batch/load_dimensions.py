"""Automated SCD Type 1 dimension synchronization and dim_date loader.

Synchronizes StreamForge warehouse dimensions from authoritative OLTP tables
in a single transaction without requiring manual SQL inserts:

- ``customers`` -> ``dim_customer`` (SCD Type 1; preserves sentinel key ``0``)
- ``products``  -> ``dim_product``  (SCD Type 1)
- ``stores``    -> ``dim_store``    (SCD Type 1)
- order dates (or explicit ``--start-date`` / ``--end-date``) -> ``dim_date``

Usage (from repository root):
    python -m batch.load_dimensions
    python -m batch.load_dimensions --dimension customer
    python -m batch.load_dimensions --dimension date \
        --start-date 2025-01-01 --end-date 2027-12-31
"""

import argparse
import sys
from datetime import date
from typing import Any

from batch.connection import get_connection
from batch.logging_config import configure_logging, get_logger

logger = get_logger(__name__)

VALID_DIMENSIONS = ("all", "customer", "product", "store", "date")


def _summarize(
    dimension: str, examined: int, inserted: int, updated: int
) -> dict[str, Any]:
    return {
        "dimension": dimension,
        "examined": examined,
        "inserted": inserted,
        "updated": updated,
        "unchanged": max(examined - inserted - updated, 0),
    }


def _count_insert_update(rows: list[tuple[Any, ...]]) -> tuple[int, int]:
    inserted = sum(1 for row in rows if bool(row[0]))
    updated = len(rows) - inserted
    return inserted, updated


def ensure_customer_sentinel(connection: Any) -> bool:
    """Ensure walk-in sentinel ``customer_key = 0`` exists without modifying it."""
    with connection.cursor() as cursor:
        cursor.execute(
            """
            INSERT INTO dim_customer (customer_key, customer_id, customer_name, email)
            OVERRIDING SYSTEM VALUE
            VALUES (0, NULL, 'Unknown/Walk-in Customer', NULL)
            ON CONFLICT (customer_key) DO NOTHING
            """
        )
        return bool(cursor.rowcount == 1)


def sync_dim_customer(connection: Any) -> dict[str, Any]:
    """Synchronize ``customers`` into ``dim_customer`` using SCD Type 1."""
    sentinel_inserted = ensure_customer_sentinel(connection)
    with connection.cursor() as cursor:
        cursor.execute("SELECT COUNT(*) FROM customers")
        count_row = cursor.fetchone()
        examined = int(count_row[0]) if count_row is not None else 0

        cursor.execute(
            """
            INSERT INTO dim_customer (customer_id, customer_name, email)
            SELECT customer_id, customer_name, email
            FROM customers
            ORDER BY customer_id
            ON CONFLICT (customer_id) DO UPDATE
            SET
                customer_name = EXCLUDED.customer_name,
                email = EXCLUDED.email
            WHERE (dim_customer.customer_name, dim_customer.email)
                IS DISTINCT FROM (EXCLUDED.customer_name, EXCLUDED.email)
            RETURNING (xmax = 0) AS inserted
            """
        )
        inserted, updated = _count_insert_update(cursor.fetchall())

    summary = _summarize("customer", examined, inserted, updated)
    summary["sentinel_inserted"] = sentinel_inserted
    return summary


def sync_dim_product(connection: Any) -> dict[str, Any]:
    """Synchronize ``products`` into ``dim_product`` using SCD Type 1."""
    with connection.cursor() as cursor:
        cursor.execute("SELECT COUNT(*) FROM products")
        count_row = cursor.fetchone()
        examined = int(count_row[0]) if count_row is not None else 0

        cursor.execute(
            """
            INSERT INTO dim_product (product_id, product_name, product_category, price)
            SELECT product_id, product_name, product_category, price
            FROM products
            ORDER BY product_id
            ON CONFLICT (product_id) DO UPDATE
            SET
                product_name = EXCLUDED.product_name,
                product_category = EXCLUDED.product_category,
                price = EXCLUDED.price
            WHERE (
                dim_product.product_name,
                dim_product.product_category,
                dim_product.price
            ) IS DISTINCT FROM (
                EXCLUDED.product_name,
                EXCLUDED.product_category,
                EXCLUDED.price
            )
            RETURNING (xmax = 0) AS inserted
            """
        )
        inserted, updated = _count_insert_update(cursor.fetchall())

    return _summarize("product", examined, inserted, updated)


def sync_dim_store(connection: Any) -> dict[str, Any]:
    """Synchronize ``stores`` into ``dim_store`` using SCD Type 1."""
    with connection.cursor() as cursor:
        cursor.execute("SELECT COUNT(*) FROM stores")
        count_row = cursor.fetchone()
        examined = int(count_row[0]) if count_row is not None else 0

        cursor.execute(
            """
            INSERT INTO dim_store (store_id, store_name, store_location)
            SELECT store_id, store_name, store_location
            FROM stores
            ORDER BY store_id
            ON CONFLICT (store_id) DO UPDATE
            SET
                store_name = EXCLUDED.store_name,
                store_location = EXCLUDED.store_location
            WHERE (dim_store.store_name, dim_store.store_location)
                IS DISTINCT FROM (EXCLUDED.store_name, EXCLUDED.store_location)
            RETURNING (xmax = 0) AS inserted
            """
        )
        inserted, updated = _count_insert_update(cursor.fetchall())

    return _summarize("store", examined, inserted, updated)


def sync_dim_date(
    connection: Any,
    *,
    start_date: date | None = None,
    end_date: date | None = None,
) -> dict[str, Any]:
    """Ensure required calendar rows exist in ``dim_date``.

    When ``start_date`` and ``end_date`` are both provided, populates that
    inclusive calendar range. Otherwise, populates all distinct dates present
    in ``orders.order_timestamp``.
    """
    if (start_date is None) != (end_date is None):
        raise ValueError("start_date and end_date must be provided together.")

    with connection.cursor() as cursor:
        if start_date is not None and end_date is not None:
            if end_date < start_date:
                raise ValueError("end_date must be on or after start_date.")
            examined = (end_date - start_date).days + 1
            cursor.execute(
                """
                INSERT INTO dim_date (
                    date_key,
                    full_date,
                    day,
                    day_name,
                    month,
                    month_name,
                    year,
                    quarter,
                    day_of_week,
                    week_of_year
                )
                SELECT
                    TO_CHAR(d, 'YYYYMMDD')::INT AS date_key,
                    d::DATE AS full_date,
                    EXTRACT(DAY FROM d)::INT AS day,
                    TRIM(TO_CHAR(d, 'Day')) AS day_name,
                    EXTRACT(MONTH FROM d)::INT AS month,
                    TRIM(TO_CHAR(d, 'Month')) AS month_name,
                    EXTRACT(YEAR FROM d)::INT AS year,
                    EXTRACT(QUARTER FROM d)::INT AS quarter,
                    EXTRACT(ISODOW FROM d)::INT AS day_of_week,
                    EXTRACT(WEEK FROM d)::INT AS week_of_year
                FROM generate_series(%s::DATE, %s::DATE, INTERVAL '1 day') AS d
                ON CONFLICT (date_key) DO NOTHING
                """,
                (start_date, end_date),
            )
            inserted = int(cursor.rowcount)
        else:
            cursor.execute("SELECT COUNT(DISTINCT order_timestamp::DATE) FROM orders")
            count_row = cursor.fetchone()
            examined = int(count_row[0]) if count_row is not None else 0

            cursor.execute(
                """
                INSERT INTO dim_date (
                    date_key,
                    full_date,
                    day,
                    day_name,
                    month,
                    month_name,
                    year,
                    quarter,
                    day_of_week,
                    week_of_year
                )
                SELECT DISTINCT
                    TO_CHAR(d, 'YYYYMMDD')::INT AS date_key,
                    d AS full_date,
                    EXTRACT(DAY FROM d)::INT AS day,
                    TRIM(TO_CHAR(d, 'Day')) AS day_name,
                    EXTRACT(MONTH FROM d)::INT AS month,
                    TRIM(TO_CHAR(d, 'Month')) AS month_name,
                    EXTRACT(YEAR FROM d)::INT AS year,
                    EXTRACT(QUARTER FROM d)::INT AS quarter,
                    EXTRACT(ISODOW FROM d)::INT AS day_of_week,
                    EXTRACT(WEEK FROM d)::INT AS week_of_year
                FROM (
                    SELECT DISTINCT order_timestamp::DATE AS d
                    FROM orders
                ) AS order_dates
                ON CONFLICT (date_key) DO NOTHING
                """
            )
            inserted = int(cursor.rowcount)

    return _summarize("date", examined, inserted, updated=0)


def load_dimensions(
    connection: Any,
    *,
    dimension: str = "all",
    start_date: date | None = None,
    end_date: date | None = None,
    commit: bool = True,
) -> list[dict[str, Any]]:
    """Synchronize one or all dimensions inside a single transaction."""
    if dimension not in VALID_DIMENSIONS:
        raise ValueError(
            f"Unsupported dimension: {dimension!r}. "
            f"Expected one of: {', '.join(VALID_DIMENSIONS)}."
        )

    targets = (
        ("customer", "product", "store", "date") if dimension == "all" else (dimension,)
    )
    results: list[dict[str, Any]] = []

    try:
        for target in targets:
            if target == "customer":
                results.append(sync_dim_customer(connection))
            elif target == "product":
                results.append(sync_dim_product(connection))
            elif target == "store":
                results.append(sync_dim_store(connection))
            elif target == "date":
                results.append(
                    sync_dim_date(
                        connection,
                        start_date=start_date,
                        end_date=end_date,
                    )
                )

        if commit:
            connection.commit()
    except Exception:
        if commit:
            connection.rollback()
        logger.exception("dimension_sync_failed dimension=%s", dimension)
        raise

    for summary in results:
        logger.info(
            "dimension_synced dimension=%s examined=%s inserted=%s "
            "updated=%s unchanged=%s",
            summary["dimension"],
            summary["examined"],
            summary["inserted"],
            summary["updated"],
            summary["unchanged"],
        )
    return results


def _parse_iso_date(raw: str) -> date:
    try:
        return date.fromisoformat(raw)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(
            f"Invalid date {raw!r}; expected YYYY-MM-DD."
        ) from exc


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Synchronize StreamForge warehouse dimensions from OLTP tables."
    )
    parser.add_argument(
        "--dimension",
        choices=VALID_DIMENSIONS,
        default="all",
        help="Dimension to synchronize (default: all).",
    )
    parser.add_argument(
        "--start-date",
        type=_parse_iso_date,
        help="Inclusive start date (YYYY-MM-DD) for dim_date range generation.",
    )
    parser.add_argument(
        "--end-date",
        type=_parse_iso_date,
        help="Inclusive end date (YYYY-MM-DD) for dim_date range generation.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    configure_logging()
    args = build_parser().parse_args(argv)

    if (args.start_date is None) != (args.end_date is None):
        logger.error(
            "invalid_argument reason=start_date_and_end_date_must_be_provided_together"
        )
        return 2
    if (
        args.start_date is not None
        and args.end_date is not None
        and args.end_date < args.start_date
    ):
        logger.error("invalid_argument reason=end_date_before_start_date")
        return 2
    if (
        args.start_date is not None or args.end_date is not None
    ) and args.dimension not in {
        "all",
        "date",
    }:
        logger.error(
            "invalid_argument reason=date_range_requires_dimension_all_or_date"
        )
        return 2

    connection = get_connection()
    try:
        load_dimensions(
            connection,
            dimension=args.dimension,
            start_date=args.start_date,
            end_date=args.end_date,
        )
    except Exception:
        return 1
    finally:
        connection.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
