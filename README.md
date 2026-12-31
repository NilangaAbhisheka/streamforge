# StreamForge

Local-first retail data-engineering pipeline built with Python 3.12, PostgreSQL 17, and `psycopg` 3.

## Quickstart

### 1. Environment & PostgreSQL

Copy `.env.example` to `.env`, configure credentials, and start PostgreSQL 17 via Docker Compose (default host port `5433` to avoid colliding with local PostgreSQL instances on `5432`):

```powershell
docker compose up -d
```

### 2. Schema Migrations & Reference Seed

```powershell
python -m batch.migrate
```

For a fresh database, apply `sql/seed.sql` to populate reference products, stores, `dim_date` (`2025-01-01`..`2027-12-31`), and the `dim_customer` walk-in sentinel (`customer_key = 0`).

### 3. Run the Unified Pipeline (`batch/pipeline.py`)

Orchestrates existing StreamForge modules directly in dependency order:

1. **generate** — deterministic synthetic `customers.csv` and `orders.json` (`batch.generator.write_synthetic_dataset`)
2. **load_customers** — customer validation, quarantine, and OLTP load (`<batch-prefix>-customers`)
3. **sync_dimensions** — SCD Type 1 sync for `dim_customer`, `dim_product`, `dim_store`, and `dim_date`
4. **load_orders** — order validation, quarantine, OLTP load, and `orders_order_id_seq` sync (`<batch-prefix>-orders`)
5. **load_fact_sales** — set-based SQL transformation (`warehouse/transform_fact_sales.sql`, `<batch-prefix>-fact-sales`)
6. **quality_checks** — `fact_sales` integrity and exact `Decimal` source-to-fact reconciliation

Example:

```powershell
python -m batch.pipeline --batch-prefix RUN-001
python -m batch.pipeline --batch-prefix RUN-002 --seed 7 --customers 10 --orders 25 --overwrite
```

Available flags (see `python -m batch.pipeline --help`):

- `--batch-prefix` (required): prefix used to derive stage batch IDs (`<prefix>-customers`, `<prefix>-orders`, `<prefix>-fact-sales`).
- `--output-dir`: directory for generated `customers.csv` and `orders.json` (default: `data/generated`).
- `--customers`: number of synthetic customers (default: `5`).
- `--orders`: number of synthetic orders (default: `10`).
- `--seed`: random seed for reproducible generation (default: `42`).
- `--starting-order-id`: first generated `order_id` (default: `1001`).
- `--invalid-rate`: probability `[0.0..1.0]` of injecting deliberate validation defects (default: `0.0`).
- `--overwrite`: allow overwriting existing generated files.

#### Batch, Failure, and Rerun Behavior

- Each stage keeps its own transaction boundaries, batch tracking, and quarantine semantics.
- Any stage or final quality-check failure stops subsequent stages immediately, logs the failing stage, prints the error to `stderr`, and exits with code `1` (invalid CLI args exit `2`).
- Reusing a completed `--batch-prefix` skips already-completed batches using the loaders' existing idempotency checks (and still runs final data-quality checks).
- Use a unique `--batch-prefix` per new run to ensure fresh batches are tracked separately.
- No automatic destructive resets or retries are performed.

### 4. Individual Stage CLIs

- `python -m batch.generator --help`
- `python -m batch.load_customers --input <csv> --batch-id <id>`
- `python -m batch.load_dimensions --help`
- `python -m batch.load_orders --input <json> --batch-id <id>`
- `python -m batch.load_fact_sales --batch-id <id>`
- `python -m batch.replay_quarantine --help`

### 5. Analytical Marts (Ordinary Views)

Added in `sql/migrations/002_analytics_indexes_and_marts.sql`:

- `mart_daily_store_sales` — daily store revenue, distinct completed orders, AOV, and registered vs walk-in breakdown.
- `mart_product_performance` — product/category units sold, revenue, distinct orders, average selling price, and revenue share.
- `mart_customer_rfm` — registered-customer recency (relative to data-derived `MAX(full_date)`), frequency, monetary value, and repeat-customer flag (excludes walk-in sentinel `0`).

### 6. Quality Checks & Tests

```powershell
ruff check .
ruff format --check .
mypy
pytest -m unit
# Integration tests require a disposable PostgreSQL 17 database whose name contains "test":
pytest -m integration
```

> **Note:** End-to-end tests execute against disposable PostgreSQL 17 containers, not against a persistent database.

## Further Documentation

- [Operations Runbook](docs/OPERATIONS_RUNBOOK.md) — fresh-clone setup, PowerShell/bash commands, connectivity checks, SQL inspection queries, troubleshooting table, isolated integration-test instructions, and Windows Task Scheduler setup (`scripts/run_pipeline.ps1`).
- [Implementation Report](docs/P1_IMPLEMENTATION_REPORT.md) — milestone history and design decisions across P0–P4.
