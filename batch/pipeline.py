"""Unified CLI pipeline runner for StreamForge.

Orchestrates existing ingestion, dimension synchronization, fact loading, and
data-quality functions in dependency order without replacing individual loader
transaction boundaries or batch/quarantine semantics:

1. Generate deterministic synthetic dataset (``customers.csv``, ``orders.json``)
2. Load customers into OLTP (``{batch_prefix}-customers``)
3. Synchronize warehouse dimensions from OLTP
4. Load orders into OLTP (``{batch_prefix}-orders``)
5. Load ``fact_sales`` via set-based SQL (``{batch_prefix}-fact-sales``)
6. Run final ``fact_sales`` data-quality and reconciliation checks

Records pipeline-level and stage-level execution history in ``pipeline_runs``
and ``pipeline_stage_runs`` via ``batch.observability_repo`` on a best-effort
basis (observability failures are logged and never mask pipeline failures).

Usage (from repository root):
    python -m batch.pipeline --batch-prefix RUN-001
    python -m batch.pipeline --batch-prefix RUN-001 --seed 7 --customers 10 \
        --orders 25 --overwrite
"""

import argparse
import sys
import time
import uuid
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from batch.connection import get_connection
from batch.customer_readers import read_customers_from_csv
from batch.generator import write_synthetic_dataset
from batch.load_customers import load_customers
from batch.load_dimensions import load_dimensions
from batch.load_fact_sales import load_fact_sales, run_fact_sales_quality_checks
from batch.load_orders import load_orders
from batch.logging_config import configure_logging, get_logger
from batch.observability_repo import (
    complete_pipeline_run,
    fail_pipeline_run,
    finish_stage_run,
    mark_pipeline_run_running,
    start_pipeline_run,
    start_stage_run,
)
from batch.order_readers import read_orders_from_json

logger = get_logger(__name__)

DEFAULT_OUTPUT_DIR = Path("data/generated")


class PipelineStageError(RuntimeError):
    """Raised when a required pipeline stage or final quality check fails."""

    def __init__(self, stage: str, message: str) -> None:
        super().__init__(f"Pipeline stage '{stage}' failed: {message}")
        self.stage = stage
        self.message = message


def _default_now() -> datetime:
    return datetime.now(UTC)


def _elapsed_ms(start_monotonic: float, monotonic_fn: Callable[[], float]) -> int:
    return max(int(round((monotonic_fn() - start_monotonic) * 1000)), 0)


def _validate_quality_checks(dq: dict[str, Any]) -> list[str]:
    failures: list[str] = []
    if not dq.get("reconciled", False):
        failures.append(
            "source-to-fact reconciliation mismatch "
            f"(eligible={dq.get('eligible_item_count')}/{dq.get('eligible_amount')}, "
            f"matched={dq.get('matched_fact_count')}/{dq.get('matched_fact_amount')})"
        )
    for key in (
        "null_violations",
        "duplicate_order_items",
        "orphan_fk_rows",
        "ineligible_status_rows",
    ):
        value = int(dq.get(key, 0))
        if value != 0:
            failures.append(f"{key}={value}")
    return failures


def _sync_dimensions_stage() -> list[dict[str, Any]]:
    connection = get_connection()
    try:
        return load_dimensions(connection, dimension="all")
    finally:
        connection.close()


def _run_quality_checks_stage() -> dict[str, Any]:
    connection = get_connection()
    try:
        return run_fact_sales_quality_checks(connection)
    finally:
        connection.close()


def _obs_exec(enabled: bool, action: str, fn: Callable[[Any], Any]) -> Any:
    """Execute a short best-effort observability write in its own transaction."""
    if not enabled:
        return None
    connection: Any = None
    try:
        connection = get_connection()
        result = fn(connection)
        connection.commit()
        return result
    except Exception:
        if connection is not None:
            try:
                connection.rollback()
            except Exception:
                pass
        logger.exception("observability_write_failed action=%s", action)
        return None
    finally:
        if connection is not None:
            try:
                connection.close()
            except Exception:
                pass


def run_pipeline(
    *,
    batch_prefix: str,
    output_dir: Path = DEFAULT_OUTPUT_DIR,
    customers_count: int = 5,
    orders_count: int = 10,
    seed: int = 42,
    starting_order_id: int = 1001,
    invalid_rate: float = 0.0,
    overwrite: bool = False,
    record_observability: bool = True,
    monotonic_fn: Callable[[], float] = time.monotonic,
    now_fn: Callable[[], datetime] = _default_now,
) -> dict[str, Any]:
    """Execute the end-to-end StreamForge batch pipeline in dependency order."""
    prefix = batch_prefix.strip()
    if not prefix:
        raise ValueError("batch_prefix must not be empty.")

    run_id = str(uuid.uuid4())
    run_start_mono = monotonic_fn()
    run_started_at = now_fn()

    customer_batch_id = f"{prefix}-customers"
    order_batch_id = f"{prefix}-orders"
    fact_batch_id = f"{prefix}-fact-sales"

    summary: dict[str, Any] = {
        "run_id": run_id,
        "batch_prefix": prefix,
        "batch_ids": {
            "customers": customer_batch_id,
            "orders": order_batch_id,
            "fact_sales": fact_batch_id,
        },
        "stages": {},
        "quality_checks_passed": False,
    }

    _obs_exec(
        record_observability,
        "start_pipeline_run",
        lambda c: start_pipeline_run(c, run_id, prefix, started_at=run_started_at),
    )
    _obs_exec(
        record_observability,
        "mark_pipeline_run_running",
        lambda c: mark_pipeline_run_running(c, run_id),
    )

    logger.info(
        "pipeline_started run_id=%s batch_prefix=%s output_dir=%s seed=%s "
        "customers=%s orders=%s starting_order_id=%s invalid_rate=%.2f",
        run_id,
        prefix,
        output_dir,
        seed,
        customers_count,
        orders_count,
        starting_order_id,
        invalid_rate,
    )

    def _begin_stage(
        stage_name: str, batch_id: str | None = None
    ) -> tuple[float, int | None]:
        t0 = monotonic_fn()
        ts = now_fn()
        stage_run_id = _obs_exec(
            record_observability,
            f"start_stage_run:{stage_name}",
            lambda c: start_stage_run(
                c, run_id, stage_name, batch_id=batch_id, started_at=ts
            ),
        )
        return t0, stage_run_id

    def _end_stage(
        stage_run_id: int | None,
        stage_name: str,
        status: str,
        t0: float,
        **metrics: Any,
    ) -> None:
        if stage_run_id is None:
            return
        duration = _elapsed_ms(t0, monotonic_fn)
        ts = now_fn()
        _obs_exec(
            record_observability,
            f"finish_stage_run:{stage_name}",
            lambda c: finish_stage_run(
                c, stage_run_id, status, duration, completed_at=ts, **metrics
            ),
        )

    def _fail_run(stage_name: str, message: str) -> None:
        duration = _elapsed_ms(run_start_mono, monotonic_fn)
        ts = now_fn()
        _obs_exec(
            record_observability,
            "fail_pipeline_run",
            lambda c: fail_pipeline_run(
                c, run_id, duration, stage_name, message, exit_code=1, completed_at=ts
            ),
        )

    # Stage 1: Synthetic data generation
    t0, sid = _begin_stage("generate")
    try:
        customers_path, orders_path = write_synthetic_dataset(
            output_dir,
            customers_count=customers_count,
            orders_count=orders_count,
            seed=seed,
            starting_order_id=starting_order_id,
            invalid_rate=invalid_rate,
            overwrite=overwrite,
        )
        summary["stages"]["generate"] = {
            "status": "completed",
            "customers_path": str(customers_path),
            "orders_path": str(orders_path),
            "seed": seed,
        }
        _end_stage(sid, "generate", "SUCCEEDED", t0)
        logger.info(
            "pipeline_stage_completed stage=generate customers_path=%s orders_path=%s",
            customers_path,
            orders_path,
        )
    except Exception as exc:
        _end_stage(sid, "generate", "FAILED", t0, error_message=str(exc))
        _fail_run("generate", str(exc))
        logger.exception("pipeline_stage_failed stage=generate")
        raise PipelineStageError("generate", str(exc)) from exc

    # Stage 2: Customer ingestion
    t0, sid = _begin_stage("load_customers", batch_id=customer_batch_id)
    try:
        customers = read_customers_from_csv(customers_path)
        load_customers(customers, customer_batch_id)
        summary["stages"]["load_customers"] = {
            "status": "completed",
            "batch_id": customer_batch_id,
            "records_read": len(customers),
        }
        _end_stage(
            sid,
            "load_customers",
            "SUCCEEDED",
            t0,
            records_received=len(customers),
        )
        logger.info(
            "pipeline_stage_completed stage=load_customers batch_id=%s read=%s",
            customer_batch_id,
            len(customers),
        )
    except Exception as exc:
        _end_stage(sid, "load_customers", "FAILED", t0, error_message=str(exc))
        _fail_run("load_customers", str(exc))
        logger.exception("pipeline_stage_failed stage=load_customers")
        raise PipelineStageError("load_customers", str(exc)) from exc

    # Stage 3: Dimension synchronization
    t0, sid = _begin_stage("sync_dimensions")
    try:
        dim_results = _sync_dimensions_stage()
        summary["stages"]["sync_dimensions"] = {
            "status": "completed",
            "dimensions": dim_results,
        }
        _end_stage(
            sid,
            "sync_dimensions",
            "SUCCEEDED",
            t0,
            records_inserted=sum(int(d.get("inserted", 0)) for d in dim_results),
            records_processed=sum(
                int(d.get("inserted", 0)) + int(d.get("updated", 0))
                for d in dim_results
            ),
            records_skipped=sum(int(d.get("unchanged", 0)) for d in dim_results),
        )
        logger.info(
            "pipeline_stage_completed stage=sync_dimensions count=%s",
            len(dim_results),
        )
    except Exception as exc:
        _end_stage(sid, "sync_dimensions", "FAILED", t0, error_message=str(exc))
        _fail_run("sync_dimensions", str(exc))
        logger.exception("pipeline_stage_failed stage=sync_dimensions")
        raise PipelineStageError("sync_dimensions", str(exc)) from exc

    # Stage 4: Order ingestion
    t0, sid = _begin_stage("load_orders", batch_id=order_batch_id)
    try:
        orders = read_orders_from_json(orders_path)
        load_orders(orders, order_batch_id)
        summary["stages"]["load_orders"] = {
            "status": "completed",
            "batch_id": order_batch_id,
            "records_read": len(orders),
        }
        _end_stage(
            sid,
            "load_orders",
            "SUCCEEDED",
            t0,
            records_received=len(orders),
        )
        logger.info(
            "pipeline_stage_completed stage=load_orders batch_id=%s read=%s",
            order_batch_id,
            len(orders),
        )
    except Exception as exc:
        _end_stage(sid, "load_orders", "FAILED", t0, error_message=str(exc))
        _fail_run("load_orders", str(exc))
        logger.exception("pipeline_stage_failed stage=load_orders")
        raise PipelineStageError("load_orders", str(exc)) from exc

    # Stage 5: Fact sales loading
    t0, sid = _begin_stage("load_fact_sales", batch_id=fact_batch_id)
    try:
        fact_result = load_fact_sales(fact_batch_id)
        if fact_result is None:
            summary["stages"]["load_fact_sales"] = {
                "status": "skipped_already_completed",
                "batch_id": fact_batch_id,
            }
            _end_stage(sid, "load_fact_sales", "SKIPPED", t0)
        else:
            summary["stages"]["load_fact_sales"] = {
                "status": "completed",
                **fact_result,
            }
            _end_stage(
                sid,
                "load_fact_sales",
                "SUCCEEDED",
                t0,
                records_received=int(fact_result.get("received_orders", 0)),
                records_inserted=int(fact_result.get("rows_inserted", 0)),
                records_processed=int(fact_result.get("rows_inserted", 0)),
                records_quarantined=int(fact_result.get("quarantined_orders", 0)),
                records_skipped=int(fact_result.get("zero_item_completed_orders", 0)),
            )
        logger.info(
            "pipeline_stage_completed stage=load_fact_sales batch_id=%s skipped=%s",
            fact_batch_id,
            fact_result is None,
        )
    except Exception as exc:
        _end_stage(sid, "load_fact_sales", "FAILED", t0, error_message=str(exc))
        _fail_run("load_fact_sales", str(exc))
        logger.exception("pipeline_stage_failed stage=load_fact_sales")
        raise PipelineStageError("load_fact_sales", str(exc)) from exc

    # Stage 6: Final data-quality and reconciliation checks
    t0, sid = _begin_stage("quality_checks")
    try:
        dq_result = _run_quality_checks_stage()
    except Exception as exc:
        _end_stage(sid, "quality_checks", "FAILED", t0, error_message=str(exc))
        _fail_run("quality_checks", str(exc))
        logger.exception("pipeline_stage_failed stage=quality_checks")
        raise PipelineStageError("quality_checks", str(exc)) from exc

    failures = _validate_quality_checks(dq_result)
    summary["stages"]["quality_checks"] = {
        "status": "passed" if not failures else "failed",
        **dq_result,
    }
    if failures:
        summary["quality_checks_passed"] = False
        reason = "; ".join(failures)
        _end_stage(sid, "quality_checks", "FAILED", t0, error_message=reason)
        _fail_run("quality_checks", reason)
        logger.error("pipeline_stage_failed stage=quality_checks reason=%s", reason)
        raise PipelineStageError("quality_checks", reason)

    _end_stage(
        sid,
        "quality_checks",
        "SUCCEEDED",
        t0,
        records_received=int(dq_result.get("eligible_item_count", 0)),
        records_processed=int(dq_result.get("matched_fact_count", 0)),
    )
    run_duration_ms = _elapsed_ms(run_start_mono, monotonic_fn)
    run_completed_at = now_fn()
    _obs_exec(
        record_observability,
        "complete_pipeline_run",
        lambda c: complete_pipeline_run(
            c, run_id, run_duration_ms, exit_code=0, completed_at=run_completed_at
        ),
    )

    summary["quality_checks_passed"] = True
    summary["duration_ms"] = run_duration_ms
    logger.info(
        "pipeline_completed run_id=%s batch_prefix=%s duration_ms=%s "
        "quality_checks_passed=True",
        run_id,
        prefix,
        run_duration_ms,
    )
    return summary


def _print_summary(summary: dict[str, Any]) -> None:
    print(
        f"StreamForge pipeline completed: batch_prefix={summary['batch_prefix']} "
        f"run_id={summary.get('run_id', '')}"
    )
    gen = summary["stages"]["generate"]
    print(
        f"  [1] generate: customers={gen['customers_path']} "
        f"orders={gen['orders_path']} seed={gen['seed']}"
    )
    cust = summary["stages"]["load_customers"]
    print(
        f"  [2] load_customers: batch_id={cust['batch_id']} read={cust['records_read']}"
    )
    dims = summary["stages"]["sync_dimensions"]["dimensions"]
    dim_parts = ", ".join(
        f"{d['dimension']}(+{d['inserted']}/~{d['updated']})" for d in dims
    )
    print(f"  [3] sync_dimensions: {dim_parts}")
    ords = summary["stages"]["load_orders"]
    print(f"  [4] load_orders: batch_id={ords['batch_id']} read={ords['records_read']}")
    fact = summary["stages"]["load_fact_sales"]
    if fact["status"] == "skipped_already_completed":
        print(
            f"  [5] load_fact_sales: batch_id={fact['batch_id']} "
            "status=skipped_already_completed"
        )
    else:
        print(
            f"  [5] load_fact_sales: batch_id={fact['batch_id']} "
            f"inserted={fact['rows_inserted']} "
            f"quarantined={fact['quarantined_orders']} "
            f"zero_item_completed={fact['zero_item_completed_orders']}"
        )
    dq = summary["stages"]["quality_checks"]
    print(
        f"  [6] quality_checks: PASSED "
        f"reconciled={dq['reconciled']} "
        f"eligible_items={dq['eligible_item_count']} "
        f"matched_items={dq['matched_fact_count']} "
        f"eligible_amount={dq['eligible_amount']}"
    )


def build_parser() -> argparse.ArgumentParser:
    return argparse.ArgumentParser(
        description=(
            "Run the unified StreamForge batch pipeline: "
            "1) generate synthetic data, 2) load customers, "
            "3) sync dimensions, 4) load orders, 5) load fact_sales, "
            "6) run data-quality and reconciliation checks. "
            "Each loader keeps its own transaction, batch tracking, and "
            "quarantine semantics; any stage failure stops subsequent stages "
            "and returns a non-zero exit code."
        )
    )


def _configure_parser() -> argparse.ArgumentParser:
    parser = build_parser()
    parser.add_argument(
        "--batch-prefix",
        required=True,
        help=(
            "Prefix used to construct stage batch IDs "
            "(<prefix>-customers, <prefix>-orders, <prefix>-fact-sales). "
            "Use a unique prefix per run; reusing a completed prefix skips "
            "already-completed batches per existing loader idempotency rules."
        ),
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=DEFAULT_OUTPUT_DIR,
        help=(
            "Directory for generated customers.csv and orders.json "
            f"(default: {DEFAULT_OUTPUT_DIR})."
        ),
    )
    parser.add_argument(
        "--customers",
        type=int,
        default=5,
        help="Number of synthetic customer records to generate (default: 5).",
    )
    parser.add_argument(
        "--orders",
        type=int,
        default=10,
        help="Number of synthetic order records to generate (default: 10).",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=42,
        help="Random seed for reproducible synthetic generation (default: 42).",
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
    args = _configure_parser().parse_args(argv)
    batch_prefix = args.batch_prefix.strip()
    if not batch_prefix:
        logger.error("invalid_argument name=batch_prefix reason=empty")
        print("Error: --batch-prefix must not be empty.", file=sys.stderr)
        return 2

    try:
        summary = run_pipeline(
            batch_prefix=batch_prefix,
            output_dir=args.output_dir,
            customers_count=args.customers,
            orders_count=args.orders,
            seed=args.seed,
            starting_order_id=args.starting_order_id,
            invalid_rate=args.invalid_rate,
            overwrite=args.overwrite,
        )
    except PipelineStageError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1
    except Exception as exc:
        print(f"ERROR: Unexpected pipeline failure: {exc}", file=sys.stderr)
        return 1

    _print_summary(summary)
    return 0


if __name__ == "__main__":
    sys.exit(main())
