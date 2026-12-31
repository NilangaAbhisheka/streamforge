# StreamForge Operations Runbook

Practical setup, execution, inspection, troubleshooting, and testing guide for running StreamForge locally with Python 3.12 and PostgreSQL 17.

> **Important:** StreamForge is a local-first batch pipeline. Do **not** run destructive reset commands (`docker compose down -v`, `TRUNCATE`, or `DROP`) against a database containing historical data you want to keep.

---

## 1. Prerequisites

- **Python:** `>=3.12` (verified on Python `3.12.6`)
- **Docker:** Docker Desktop / Engine with Docker Compose v2
- **Git:** for cloning and managing the repository

---

## 2. Fresh-Clone Bootstrap (Initial Setup)

Run all commands from the repository root (`streamforge/`).

### 2.1 Create a Virtual Environment & Install Dependencies

**Windows PowerShell:**

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -e ".[dev]"
```

**bash / zsh:**

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -e ".[dev]"
```

Runtime dependencies (`psycopg[binary]`, `python-dotenv`) and dev tools (`pytest`, `ruff`, `mypy`) are declared in `pyproject.toml`.

### 2.2 Configure Environment Variables

Copy `.env.example` to `.env`:

**PowerShell:**

```powershell
Copy-Item .env.example .env
```

**bash / zsh:**

```bash
cp .env.example .env
```

Key variables used by `docker-compose.yml` and `batch/connection.py`:

| Variable | Required | Default | Purpose |
|---|---|---|---|
| `STREAMFORGE_HOST_PORT` | No | `5433` | Host port published by Docker Compose (internal container port stays `5432`) |
| `POSTGRES_HOST` | Yes | `localhost` | Database host for Python loaders |
| `POSTGRES_PORT` | Yes | `5433` | Client port; must match `STREAMFORGE_HOST_PORT` from the host (use `5432` inside Compose network) |
| `POSTGRES_DB` | Yes | `streamforge` | Database name |
| `POSTGRES_USER` | Yes | `streamforge` | Database user |
| `POSTGRES_PASSWORD` | Yes | *(set in `.env`)* | Database password |
| `POSTGRES_CONNECT_TIMEOUT` | No | `5` | Connection timeout in seconds |
| `POSTGRES_STATEMENT_TIMEOUT_MS` | No | `30000` | Per-statement timeout in milliseconds |
| `POSTGRES_CONNECT_MAX_ATTEMPTS` | No | `3` | Bounded retries for transient connection errors |
| `POSTGRES_CONNECT_BACKOFF_SECONDS` | No | `0.5` | Initial exponential backoff in seconds |
| `POSTGRES_CONNECT_MAX_BACKOFF_SECONDS` | No | `5.0` | Maximum backoff cap in seconds |
| `STREAMFORGE_LOG_LEVEL` | No | `INFO` | Logging verbosity (`batch/logging_config.py`) |

> **Port collision tip:** `STREAMFORGE_HOST_PORT` defaults to `5433` specifically to avoid colliding with another local PostgreSQL service on `5432`.

### 2.3 Start PostgreSQL 17 & Verify Readiness

```powershell
docker compose up -d
docker compose ps
docker exec streamforge-postgres pg_isready -U streamforge -d streamforge
```

Expected: container status `healthy` and `accepting connections`.

### 2.4 Apply Schema Migrations & Reference Seed Data

Preview pending migrations without modifying the database:

```powershell
python -m batch.migrate --dry-run
```

Apply pending migrations (`001_initial_schema.sql`, `002_analytics_indexes_and_marts.sql`):

```powershell
python -m batch.migrate
```

For a **fresh database**, load idempotent reference/seed data (`products`, `stores`, `dim_date` for `2025-01-01`..`2027-12-31`, and `dim_customer` sentinel `customer_key = 0`):

```powershell
Get-Content sql/seed.sql -Raw | docker exec -i streamforge-postgres psql -U streamforge -d streamforge -v ON_ERROR_STOP=1
```

On bash/zsh:

```bash
docker exec -i streamforge-postgres psql -U streamforge -d streamforge -v ON_ERROR_STOP=1 < sql/seed.sql
```

### 2.5 Verify Python Database Connectivity & Target Identity

Run a read-only check using `batch.connection.get_connection()`:

```powershell
python -c "from batch.connection import get_connection; c = get_connection(); cur = c.cursor(); cur.execute('SELECT current_database(), current_user, version()'); print(cur.fetchone()); c.close()"
```

Confirm `current_database` is `streamforge` (not an unrelated database).

---

## 3. Running the Unified Pipeline (`batch/pipeline.py`)

`batch/pipeline.py` orchestrates existing stage functions directly in dependency order:

1. `generate` — writes deterministic `customers.csv` and `orders.json`
2. `load_customers` — batch ID `<prefix>-customers`
3. `sync_dimensions` — SCD Type 1 sync for `dim_customer`, `dim_product`, `dim_store`, `dim_date`
4. `load_orders` — batch ID `<prefix>-orders` (includes `orders_order_id_seq` sync)
5. `load_fact_sales` — batch ID `<prefix>-fact-sales` (set-based `warehouse/transform_fact_sales.sql`)
6. `quality_checks` — `run_fact_sales_quality_checks()` (exact `Decimal` reconciliation + integrity checks)

### Basic & Reproducible Examples

```powershell
# Default synthetic run (5 customers, 10 orders, seed 42, output data/generated/)
python -m batch.pipeline --batch-prefix RUN-001

# Custom deterministic run
python -m batch.pipeline --batch-prefix RUN-002 --seed 7 --customers 10 --orders 25 --starting-order-id 2001 --output-dir data/generated --overwrite
```

Show all flags:

```powershell
python -m batch.pipeline --help
```

### Transaction, Failure, and Rerun Semantics

- **Independent stage transactions:** The pipeline is **not** one giant database transaction. Each loader owns its transaction, batch record in `pipeline_batches`, and quarantine inserts in `pipeline_quarantine`.
- **Fail-fast:** If any stage or final quality check fails, subsequent stages do not execute, the failing stage is logged and printed to `stderr`, and the process exits with code `1`.
- **Invalid CLI args:** Empty `--batch-prefix` exits with code `2`.
- **Success:** Exit code `0` only when all 6 stages and all final quality checks pass.
- **Safe reruns:** Reusing a completed `--batch-prefix` skips already-completed batches via existing loader idempotency checks and still executes final quality checks.
- **Interrupted runs:** Earlier completed stages remain committed. Rerunning with the same `--batch-prefix` skips completed stages and proceeds with remaining work.
- **New runs:** Always use a new unique `--batch-prefix` when loading fresh data so batch tracking stays distinct.
- **No automatic resets or retries:** Only transient connection-establishment errors are retried (bounded by `POSTGRES_CONNECT_MAX_ATTEMPTS`).

### Running Individual Stages

```powershell
python -m batch.generator --output-dir data/generated --customers 5 --orders 10 --seed 42
python -m batch.load_customers --input data/generated/customers.csv --batch-id RUN-003-customers
python -m batch.load_dimensions --dimension all
python -m batch.load_orders --input data/generated/orders.json --batch-id RUN-003-orders
python -m batch.load_fact_sales --batch-id RUN-003-fact-sales
python -m batch.replay_quarantine --list --limit 20
```

---

## 4. Operational Inspection Queries (Read-Only)

Run via `psql` against your target database (example uses `streamforge-postgres`):

```sql
-- 1. Applied migrations
SELECT version, applied_at
FROM schema_migrations
ORDER BY version;

-- 2. Recent batch status and counts
SELECT batch_id, pipeline_name, status, records_received,
       records_processed, records_quarantined, records_skipped,
       started_at, completed_at
FROM pipeline_batches
ORDER BY started_at DESC
LIMIT 20;

-- 3. Pending quarantine records
SELECT quarantine_id, source, batch_id, source_record_id,
       failure_type, status, failure_reason, created_at
FROM pipeline_quarantine
WHERE status = 'PENDING'
ORDER BY created_at DESC
LIMIT 20;

-- 4. Order identity sequence drift check
SELECT pg_get_serial_sequence('public.orders', 'order_id') AS seq_name,
       (SELECT COALESCE(MAX(order_id), 0) FROM orders) AS max_order_id,
       (SELECT last_value FROM orders_order_id_seq) AS seq_last_value,
       (SELECT is_called FROM orders_order_id_seq) AS seq_is_called;

-- 5. Analytical marts spot check (requires migration 002)
SELECT * FROM mart_daily_store_sales ORDER BY full_date DESC, store_id LIMIT 10;
SELECT * FROM mart_product_performance ORDER BY revenue DESC LIMIT 10;
SELECT * FROM mart_customer_rfm ORDER BY monetary_value DESC LIMIT 10;
```

---

## 5. Troubleshooting

| Symptom | Likely Cause | Diagnostic / Resolution |
|---|---|---|
| `ValueError: Missing required environment variable: POSTGRES_*` | `.env` missing or incomplete | Copy `.env.example` to `.env` and populate required variables. |
| Connection refused on `localhost:5433` | Postgres container stopped or wrong port | Check `docker compose ps` and confirm `POSTGRES_PORT` matches `STREAMFORGE_HOST_PORT`. |
| Authentication failed (`SQLSTATE 28P01`) | Wrong `POSTGRES_PASSWORD` or `POSTGRES_USER` | Verify credentials in `.env` match the container environment. Not retried automatically. |
| `Checksum mismatch for already-applied migration` | An applied migration file was edited | Do not modify applied migrations; add a new numbered SQL file instead. |
| `FileExistsError: Refusing to overwrite existing file` | Generated `customers.csv`/`orders.json` already exist | Choose a new `--output-dir` or pass `--overwrite`. |
| `orders` duplicate PK on manual auto-generated insert | Legacy DB sequence lagged behind explicit IDs | Next explicit-ID `load_orders` run automatically calls `sync_order_id_sequence()`. |
| `fact_sales` quarantine `FACT_VALIDATION_ERROR` | Completed order `order_total` != `SUM(quantity * unit_price)` | Inspect `pipeline_quarantine`; fix authoritative OLTP data rather than mutating `fact_sales`. |
| `zero_item_order_ids` warning in logs | Existing `COMPLETED` order with 0 line items | Data-quality exception surfaced by P2-2; no fact rows are fabricated. |
| `load_fact_sales` returns `skipped_already_completed` | Reused a `--batch-prefix` whose fact batch already completed | Expected idempotent behavior; use a unique `--batch-prefix` for a new run. |
| Exit code `1` from `batch.pipeline` | Stage failure or final DQ check failure | Check `ERROR: Pipeline stage '<stage>' failed:` on `stderr` and inspect `pipeline_batches` / `pipeline_quarantine`. |
| Exit code `2` from `batch.pipeline` | Invalid CLI argument (e.g. blank `--batch-prefix`) | Correct CLI flags and rerun. |

---

## 6. Testing & Quality Workflow

| Check | Command | Requires PostgreSQL? |
|---|---|---|
| Ruff lint | `ruff check .` | No |
| Ruff format | `ruff format --check .` | No |
| Static typing | `mypy` | No |
| Unit tests | `pytest -m unit` | No |
| Integration tests | `pytest -m integration` | Yes (`STREAMFORGE_TEST_DATABASE_URL`) |
| Full test suite | `pytest` | Yes (`STREAMFORGE_TEST_DATABASE_URL`) |

### Integration Test Database Isolation

Integration tests **require** `STREAMFORGE_TEST_DATABASE_URL` pointing to a fresh, disposable PostgreSQL 17 database whose name contains `test` (enforced by `tests/integration/conftest.py`). They never fall back to `.env`. Keep the test database separate from walkthrough/demo runs that insert order IDs `1001..1005`.

**PowerShell example (disposable container):**

```powershell
docker run -d --name streamforge-test-pg --tmpfs /var/lib/postgresql/data `
  -e POSTGRES_DB=streamforge_test -e POSTGRES_USER=streamforge_test `
  -e POSTGRES_PASSWORD=test_password -p 127.0.0.1:5439:5432 postgres:17

$env:STREAMFORGE_TEST_DATABASE_URL = "postgresql://streamforge_test:test_password@127.0.0.1:5439/streamforge_test"
pytest -m integration -v

# Clean up only the disposable container created above:
docker rm -f streamforge-test-pg
```

**bash / zsh example:**

```bash
export STREAMFORGE_TEST_DATABASE_URL="postgresql://streamforge_test:test_password@127.0.0.1:5439/streamforge_test"
pytest -m integration -v
```

---

## 7. Unattended Scheduling with Windows Task Scheduler (P4-2)

### Why Windows Task Scheduler

The original roadmap mentioned Dagster/Airflow as heavier options. For a single-user, local-first portfolio project running on Windows, Windows Task Scheduler is the smallest reliable option:

- Zero new Python dependencies, metadata databases, or background daemons.
- Reuses `python -m batch.pipeline` directly via `scripts/run_pipeline.ps1`.
- Natively prevents overlapping runs with **Do not start a new instance**.
- Leaves the pipeline itself completely independent of the scheduler.

### What `scripts/run_pipeline.ps1` Handles

- Resolves the project root from `$PSScriptRoot` (safe regardless of caller working directory).
- Selects `.venv\Scripts\python.exe` and fails clearly (exit `1`) if missing.
- Switches into the project root (`Push-Location`) so `.env` and relative paths resolve reliably without printing credentials.
- Generates a unique timestamped batch prefix (`sched-yyyyMMdd-HHmmss`) when `-BatchPrefix` is omitted.
- Passes `--overwrite` by default so recurring runs do not fail with `FileExistsError` on `data/generated/`.
- Captures stdout and stderr to `logs/pipeline-<BatchPrefix>.log` (ignored by Git via `.gitignore`).
- Preserves and returns the pipeline's exact exit code (`0`, `1`, or `2`).

### Recurring Execution & Synthetic ID Note

With default arguments (`-Seed 42 -StartingOrderId 1001`), repeated runs are **safe and idempotent** — existing `order_id`s are skipped by `load_orders` and duplicate customer emails are quarantined as `DUPLICATE_RECORD`. To generate a fresh batch of orders on each run, pass distinct `-Seed` and `-StartingOrderId` values.

### Test the Wrapper Manually First

```powershell
# Run from any directory to verify project-root resolution
powershell.exe -NoProfile -ExecutionPolicy Bypass -File "C:\Users\Nilanga\Desktop\streamforge\scripts\run_pipeline.ps1" -BatchPrefix "MANUAL-TEST-001"
```

Inspect the created log under `logs\pipeline-MANUAL-TEST-001.log` and confirm exit code `$LASTEXITCODE`.

### Register the Task Manually (Task Scheduler GUI)

> **Note:** StreamForge does **not** register any scheduled task automatically. Registering and verifying the task is a user-controlled step.

1. Open **Task Scheduler** (`taskschd.msc`) → **Create Task...**
2. **General** tab:
   - Name: `StreamForge Daily Pipeline`
   - Security options: choose **Run only when user is logged on** for easiest testing, or **Run whether user is logged on or not** for unattended runs (requires Docker Desktop / PostgreSQL to be running).
3. **Triggers** tab → **New...**
   - Begin the task: **On a schedule** → **Daily** (e.g. `02:00:00`).
4. **Actions** tab → **New...**
   - Action: **Start a program**
   - Program/script: `powershell.exe`
   - Add arguments: `-NoProfile -ExecutionPolicy Bypass -File "C:\Users\Nilanga\Desktop\streamforge\scripts\run_pipeline.ps1"`
   - Start in: `C:\Users\Nilanga\Desktop\streamforge`
5. **Settings** tab:
   - Check **Allow task to be run on demand**.
   - Check **Stop the task if it runs longer than:** (e.g. `1 hour`).
   - *If the task is already running, then the following rule applies:* **Do not start a new instance** (prevents overlapping runs).
6. Click **OK** to save.

### Manage, Inspect, and Diagnose

- **Run manually:** Right-click task → **Run**.
- **Disable / Re-enable / Delete:** Right-click task → **Disable** / **Enable** / **Delete**.
- **Last Run Result:** `0x0` = success; `0x1` = stage/DQ failure or missing `.venv` Python; `0x2` = invalid CLI argument.
- **Logs & History:** Check the **History** tab in Task Scheduler and the matching `logs\pipeline-<batch-prefix>.log` file.
- **PostgreSQL unavailable:** Confirm Docker Desktop is running and `docker compose ps` shows `streamforge-postgres` healthy. The wrapper exits `1` after bounded transient connection retries.

### Verification Distinction

- **Manual pipeline execution** (`python -m batch.pipeline ...`) ≠ **wrapper execution** (`scripts/run_pipeline.ps1`) ≠ **Task Scheduler execution** (task registered and triggered by Task Scheduler). Only mark Task Scheduler verified after you register and run the task yourself.

---

## 8. Pipeline Observability & Execution History (P5-1)

Migration `sql/migrations/003_pipeline_observability.sql` adds two additive tables:

- `pipeline_runs` — one row per `batch.pipeline` execution (`run_id`, `batch_prefix`, `status`, UTC `started_at`/`completed_at`, monotonic `duration_ms`, `exit_code`, `failure_stage`, `error_message`).
- `pipeline_stage_runs` — one row per stage (`generate`, `load_customers`, `sync_dimensions`, `load_orders`, `load_fact_sales`, `quality_checks`) with `status` (`STARTED`, `SUCCEEDED`, `FAILED`, `SKIPPED`), `duration_ms`, optional `batch_id`, and stage-level counts.

> **Note:** Observability writes are best-effort in short independent transactions so existing loader transaction boundaries remain unchanged and an observability error never masks a pipeline failure.

### Historical Inspection Queries (Read-Only)

```sql
-- Recent pipeline runs
SELECT run_id, batch_prefix, status, duration_ms, exit_code,
       failure_stage, started_at, completed_at
FROM pipeline_runs
ORDER BY started_at DESC
LIMIT 20;

-- Stage-level breakdown for a specific run
SELECT stage_name, status, duration_ms, batch_id,
       records_received, records_processed, records_inserted,
       records_skipped, records_quarantined, error_message
FROM pipeline_stage_runs
WHERE run_id = '<run-uuid>'
ORDER BY stage_run_id;

-- Failed runs and error context
SELECT run_id, batch_prefix, failure_stage, error_message, started_at
FROM pipeline_runs
WHERE status = 'FAILED'
ORDER BY started_at DESC
LIMIT 20;
```
