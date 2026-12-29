"""Set-based fact_sales loader and warehouse reconciliation checks.

Executes ``warehouse/transform_fact_sales.sql`` in a single PostgreSQL
``INSERT ... SELECT`` statement, replacing legacy per-order / per-item /
per-dimension N+1 lookups.
"""

import argparse
import sys
from decimal import Decimal
from pathlib import Path
from typing import Any

from batch.connection import get_connection
from batch.logging_config import configure_logging, get_logger
from batch.ops_repo import (
    batch_already_completed,
    complete_batch,
    quarantine_record,
    record_batch_failure,
    start_batch,
)

logger = get_logger(__name__)

PIPELINE_NAME = "fact_sales_batch"
TRANSFORM_SQL_PATH = (
    Path(__file__).resolve().parent.parent / "warehouse" / "transform_fact_sales.sql"
)


def load_transform_sql(sql_path: Path = TRANSFORM_SQL_PATH) -> str:
    """Load the set-based fact_sales SQL transformation from disk."""
    return sql_path.read_text(encoding="utf-8")


def get_source_order_summary(connection: Any) -> dict[str, Any]:
    """Return status-level source order counts and excluded amounts in one query."""
    with connection.cursor() as cursor:
        cursor.execute(
            """
            WITH order_totals AS (
                SELECT
                    oi.order_id,
                    COUNT(*)::INT AS item_count,
                    COALESCE(SUM(oi.quantity * oi.unit_price), 0) AS calculated_total
                FROM order_items oi
                GROUP BY oi.order_id
            )
            SELECT
                COUNT(*)::INT AS total_orders,
                COUNT(*) FILTER (WHERE o.status = 'COMPLETED')::INT AS completed_orders,
                COUNT(*) FILTER (
                    WHERE o.status = 'COMPLETED'
                      AND COALESCE(ot.item_count, 0) = 0
                )::INT AS zero_item_completed_orders,
                COUNT(*) FILTER (
                    WHERE o.status = 'COMPLETED'
                      AND COALESCE(ot.item_count, 0) > 0
                      AND ot.calculated_total <> o.order_total
                )::INT AS mismatched_completed_orders,
                COUNT(*) FILTER (WHERE o.status = 'REFUNDED')::INT AS refunded_orders,
                COALESCE(
                    SUM(o.order_total) FILTER (WHERE o.status = 'REFUNDED'),
                    0
                ) AS refunded_amount,
                COUNT(*) FILTER (WHERE o.status = 'CANCELLED')::INT AS cancelled_orders,
                COUNT(*) FILTER (
                    WHERE o.status NOT IN ('COMPLETED', 'REFUNDED', 'CANCELLED')
                )::INT AS other_status_orders
            FROM orders o
            LEFT JOIN order_totals ot ON ot.order_id = o.order_id
            """
        )
        row = cursor.fetchone()

    assert row is not None
    return {
        "total_orders": int(row[0]),
        "completed_orders": int(row[1]),
        "zero_item_completed_orders": int(row[2]),
        "mismatched_completed_orders": int(row[3]),
        "refunded_orders": int(row[4]),
        "refunded_amount": Decimal(str(row[5])),
        "cancelled_orders": int(row[6]),
        "other_status_orders": int(row[7]),
    }


def _quarantine_ineligible_completed_orders(
    connection: Any,
    batch_id: str,
) -> tuple[int, int]:
    """Quarantine completed orders failing total reconciliation or dim lookups.

    Returns ``(mismatched_count, missing_dim_count)``.
    """
    mismatched_count = 0
    missing_dim_count = 0

    with connection.cursor() as cursor:
        cursor.execute(
            """
            WITH order_totals AS (
                SELECT
                    oi.order_id,
                    COUNT(*)::INT AS item_count,
                    SUM(oi.quantity * oi.unit_price) AS calculated_total,
                    jsonb_agg(
                        jsonb_build_object(
                            'order_item_id', oi.order_item_id,
                            'product_id', oi.product_id,
                            'quantity', oi.quantity,
                            'unit_price', oi.unit_price::TEXT
                        )
                        ORDER BY oi.order_item_id
                    ) AS items
                FROM order_items oi
                GROUP BY oi.order_id
            )
            SELECT
                o.order_id,
                o.customer_id,
                o.store_id,
                o.order_timestamp,
                o.status,
                o.order_total,
                ot.calculated_total,
                ot.items
            FROM orders o
            JOIN order_totals ot ON ot.order_id = o.order_id
            WHERE o.status = 'COMPLETED'
              AND ot.item_count > 0
              AND ot.calculated_total <> o.order_total
            ORDER BY o.order_id
            """
        )
        mismatched_rows = cursor.fetchall()

    for row in mismatched_rows:
        order_id, customer_id, store_id, ts, status, stored, calc, items = row
        raw_order = {
            "order_id": order_id,
            "customer_id": customer_id,
            "store_id": store_id,
            "order_timestamp": str(ts),
            "status": status,
            "order_total": str(stored),
            "items": items,
        }
        quarantine_record(
            connection,
            PIPELINE_NAME,
            raw_order,
            f"Order total mismatch: stored={stored}, calculated={calc}",
            "FACT_VALIDATION_ERROR",
            batch_id,
            source_record_id=str(order_id),
        )
        mismatched_count += 1

    with connection.cursor() as cursor:
        cursor.execute(
            """
            WITH order_totals AS (
                SELECT
                    oi.order_id,
                    COUNT(*)::INT AS item_count,
                    SUM(oi.quantity * oi.unit_price) AS calculated_total,
                    jsonb_agg(
                        jsonb_build_object(
                            'order_item_id', oi.order_item_id,
                            'product_id', oi.product_id,
                            'quantity', oi.quantity,
                            'unit_price', oi.unit_price::TEXT
                        )
                        ORDER BY oi.order_item_id
                    ) AS items,
                    BOOL_OR(dp.product_key IS NULL) AS missing_product
                FROM order_items oi
                LEFT JOIN dim_product dp ON dp.product_id = oi.product_id
                GROUP BY oi.order_id
            )
            SELECT
                o.order_id,
                o.customer_id,
                o.store_id,
                o.order_timestamp,
                o.status,
                o.order_total,
                ot.items,
                (o.customer_id IS NOT NULL AND dc.customer_key IS NULL) AS missing_cust,
                (ds.store_key IS NULL) AS missing_store,
                (dd.date_key IS NULL) AS missing_date,
                ot.missing_product
            FROM orders o
            JOIN order_totals ot
                ON ot.order_id = o.order_id
               AND ot.item_count > 0
               AND ot.calculated_total = o.order_total
            LEFT JOIN dim_customer dc
                ON o.customer_id IS NOT NULL AND dc.customer_id = o.customer_id
            LEFT JOIN dim_store ds ON ds.store_id = o.store_id
            LEFT JOIN dim_date dd ON dd.full_date = o.order_timestamp::DATE
            WHERE o.status = 'COMPLETED'
              AND (
                  (o.customer_id IS NOT NULL AND dc.customer_key IS NULL)
                  OR ds.store_key IS NULL
                  OR dd.date_key IS NULL
                  OR ot.missing_product
              )
            ORDER BY o.order_id
            """
        )
        missing_dim_rows = cursor.fetchall()

    for row in missing_dim_rows:
        (
            order_id,
            customer_id,
            store_id,
            ts,
            status,
            stored,
            items,
            missing_cust,
            missing_store,
            missing_date,
            missing_product,
        ) = row
        reasons = []
        if missing_cust:
            reasons.append(f"customer_id={customer_id}")
        if missing_store:
            reasons.append(f"store_id={store_id}")
        if missing_date:
            reasons.append(f"date={ts.date()}")
        if missing_product:
            reasons.append("product_id")
        raw_order = {
            "order_id": order_id,
            "customer_id": customer_id,
            "store_id": store_id,
            "order_timestamp": str(ts),
            "status": status,
            "order_total": str(stored),
            "items": items,
        }
        quarantine_record(
            connection,
            PIPELINE_NAME,
            raw_order,
            f"Dimension lookup failed for: {', '.join(reasons)}",
            "REFERENCE_ERROR",
            batch_id,
            source_record_id=str(order_id),
        )
        missing_dim_count += 1

    return mismatched_count, missing_dim_count


def run_fact_sales_quality_checks(connection: Any) -> dict[str, Any]:
    """Run set-based data-quality and reconciliation checks on ``fact_sales``."""
    with connection.cursor() as cursor:
        cursor.execute(
            """
            SELECT
                COUNT(*) FILTER (
                    WHERE order_id IS NULL
                       OR order_item_id IS NULL
                       OR product_key IS NULL
                       OR customer_key IS NULL
                       OR store_key IS NULL
                       OR date_key IS NULL
                       OR quantity IS NULL
                       OR unit_price IS NULL
                       OR sales_amount IS NULL
                )::INT AS null_violations,
                (
                    SELECT COUNT(*)::INT
                    FROM (
                        SELECT order_item_id
                        FROM fact_sales
                        GROUP BY order_item_id
                        HAVING COUNT(*) > 1
                    ) dups
                ) AS duplicate_order_items,
                (
                    SELECT COUNT(*)::INT
                    FROM fact_sales fs
                    LEFT JOIN dim_customer dc ON dc.customer_key = fs.customer_key
                    LEFT JOIN dim_product dp ON dp.product_key = fs.product_key
                    LEFT JOIN dim_store ds ON ds.store_key = fs.store_key
                    LEFT JOIN dim_date dd ON dd.date_key = fs.date_key
                    WHERE dc.customer_key IS NULL
                       OR dp.product_key IS NULL
                       OR ds.store_key IS NULL
                       OR dd.date_key IS NULL
                ) AS orphan_fk_rows,
                (
                    SELECT COUNT(*)::INT
                    FROM fact_sales fs
                    JOIN orders o ON o.order_id = fs.order_id
                    WHERE o.status <> 'COMPLETED'
                ) AS ineligible_status_rows
            FROM fact_sales
            """
        )
        dq_row = cursor.fetchone()
        assert dq_row is not None

        cursor.execute(
            """
            WITH order_totals AS (
                SELECT
                    oi.order_id,
                    COUNT(*)::INT AS item_count,
                    SUM(oi.quantity * oi.unit_price) AS calculated_total
                FROM order_items oi
                GROUP BY oi.order_id
            ),
            eligible_items AS (
                SELECT
                    oi.order_item_id,
                    (oi.quantity * oi.unit_price) AS line_amount
                FROM orders o
                JOIN order_totals ot
                    ON ot.order_id = o.order_id
                   AND ot.item_count > 0
                   AND ot.calculated_total = o.order_total
                JOIN order_items oi ON oi.order_id = o.order_id
                JOIN dim_product dp ON dp.product_id = oi.product_id
                JOIN dim_store ds ON ds.store_id = o.store_id
                JOIN dim_date dd ON dd.full_date = o.order_timestamp::DATE
                LEFT JOIN dim_customer dc
                    ON o.customer_id IS NOT NULL AND dc.customer_id = o.customer_id
                WHERE o.status = 'COMPLETED'
                  AND (o.customer_id IS NULL OR dc.customer_key IS NOT NULL)
            )
            SELECT
                (SELECT COUNT(*)::INT FROM eligible_items) AS eligible_item_count,
                (
                    SELECT COALESCE(SUM(line_amount), 0) FROM eligible_items
                ) AS eligible_amount,
                (
                    SELECT COUNT(*)::INT
                    FROM fact_sales fs
                    JOIN eligible_items ei ON ei.order_item_id = fs.order_item_id
                ) AS matched_fact_count,
                (
                    SELECT COALESCE(SUM(fs.sales_amount), 0)
                    FROM fact_sales fs
                    JOIN eligible_items ei ON ei.order_item_id = fs.order_item_id
                ) AS matched_fact_amount,
                (
                    SELECT ARRAY_AGG(o.order_id ORDER BY o.order_id)
                    FROM orders o
                    LEFT JOIN order_totals ot ON ot.order_id = o.order_id
                    WHERE o.status = 'COMPLETED'
                      AND COALESCE(ot.item_count, 0) = 0
                ) AS zero_item_order_ids
            """
        )
        rec_row = cursor.fetchone()
        assert rec_row is not None

    status_summary = get_source_order_summary(connection)
    eligible_count = int(rec_row[0])
    eligible_amount = Decimal(str(rec_row[1]))
    matched_count = int(rec_row[2])
    matched_amount = Decimal(str(rec_row[3]))
    zero_item_order_ids = list(rec_row[4]) if rec_row[4] is not None else []

    return {
        "null_violations": int(dq_row[0]),
        "duplicate_order_items": int(dq_row[1]),
        "orphan_fk_rows": int(dq_row[2]),
        "ineligible_status_rows": int(dq_row[3]),
        "eligible_item_count": eligible_count,
        "matched_fact_count": matched_count,
        "eligible_amount": eligible_amount,
        "matched_fact_amount": matched_amount,
        "reconciled": (
            eligible_count == matched_count and eligible_amount == matched_amount
        ),
        "zero_item_order_ids": zero_item_order_ids,
        "status_summary": status_summary,
    }


def load_fact_sales(batch_id: str) -> dict[str, Any] | None:
    """Execute set-based fact_sales transformation with batch tracking."""
    connection = get_connection()
    records_received = 0
    batch_started = False

    try:
        if batch_already_completed(connection, batch_id, PIPELINE_NAME):
            logger.info("batch_skipped batch_id=%s reason=already_completed", batch_id)
            return None

        source_summary = get_source_order_summary(connection)
        records_received = source_summary["completed_orders"]

        start_batch(connection, batch_id, PIPELINE_NAME, records_received)
        batch_started = True

        mismatched_count, missing_dim_count = _quarantine_ineligible_completed_orders(
            connection, batch_id
        )
        records_quarantined = mismatched_count + missing_dim_count

        transform_sql = load_transform_sql()
        with connection.cursor() as cursor:
            cursor.execute(transform_sql)
            rows_inserted = int(cursor.rowcount)

        dq = run_fact_sales_quality_checks(connection)
        if not dq["reconciled"]:
            raise RuntimeError(
                "Fact sales reconciliation failed: "
                f"eligible=({dq['eligible_item_count']}, {dq['eligible_amount']}), "
                f"matched=({dq['matched_fact_count']}, {dq['matched_fact_amount']})."
            )

        zero_item_skipped = source_summary["zero_item_completed_orders"]
        records_processed = rows_inserted
        records_skipped = zero_item_skipped

        complete_batch(
            connection,
            batch_id,
            records_processed,
            records_quarantined,
            records_skipped,
        )
        connection.commit()

        logger.info(
            "batch_completed batch_id=%s received_orders=%s items_inserted=%s "
            "quarantined_orders=%s zero_item_completed=%s refunded_excluded=%s "
            "cancelled_excluded=%s other_excluded=%s",
            batch_id,
            records_received,
            records_processed,
            records_quarantined,
            zero_item_skipped,
            source_summary["refunded_orders"],
            source_summary["cancelled_orders"],
            source_summary["other_status_orders"],
        )
        if dq["zero_item_order_ids"]:
            logger.warning(
                "dq_zero_item_completed_orders batch_id=%s order_ids=%s",
                batch_id,
                dq["zero_item_order_ids"],
            )
        return {
            "batch_id": batch_id,
            "received_orders": records_received,
            "rows_inserted": rows_inserted,
            "quarantined_orders": records_quarantined,
            "zero_item_completed_orders": zero_item_skipped,
            "refunded_orders": source_summary["refunded_orders"],
            "refunded_amount": source_summary["refunded_amount"],
            "cancelled_orders": source_summary["cancelled_orders"],
            "other_status_orders": source_summary["other_status_orders"],
            "reconciled": dq["reconciled"],
        }
    except Exception:
        connection.rollback()
        if batch_started:
            record_batch_failure(connection, batch_id, PIPELINE_NAME, records_received)
        logger.exception("batch_failed batch_id=%s", batch_id)
        raise
    finally:
        connection.close()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Load completed OLTP orders into fact_sales via set-based SQL."
    )
    parser.add_argument(
        "--batch-id",
        required=True,
        help="Unique batch identifier recorded in pipeline_batches.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    configure_logging()
    args = build_parser().parse_args(argv)
    batch_id = args.batch_id.strip()
    if not batch_id:
        logger.error("invalid_argument name=batch_id reason=empty")
        return 2
    try:
        load_fact_sales(batch_id)
    except Exception:
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
