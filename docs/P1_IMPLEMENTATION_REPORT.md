# StreamForge — P1 Implementation Report (P1-1 through P1-5)

> **Status:** Closed out — P0 and P1 are complete, published to `origin/main`, and verified by GitHub Actions CI (`52544255582` on `2123894`).
>
> **Companion Reference:** [`docs/PROJECT_HANDOVER.md`](PROJECT_HANDOVER.md) (preserved untouched).

---

## 0. Progress Summary

| Milestone | Status | Commit | CI Run |
|---|---|---|---|
| P0-1 — Reproducible PostgreSQL initialization | Published (`origin/main`) | `4334b06` | Covered by P0-4+ |
| P0-2 — Python package & import cleanup | Published (`origin/main`) | `c106de7` | Covered by P0-4+ |
| P0-3 — Versioned SQL schema migrations | Published (`origin/main`) | `ed5c264` | Covered by P0-4+ |
| P0-4 — Automated testing, Ruff, mypy & CI | Published (`origin/main`) | `5db2b0a` | `52461860920` (`success`) |
| P1-1 — Shared DB helper, timeouts, retry, logging | Published (`origin/main`) | `92aaa71` | `52464844407` (`success`) |
| P1-2 — Shared batch & quarantine repository | Published (`origin/main`) | `40b8eeb` | `52466415049` (`success`) |
| P1-3 — Validation gaps & static `SAVEPOINT` | Published (`origin/main`) | `8e5a7df` | `52523646049` (`success`) |
| P1-4 — Synthetic data generator & loader CLIs | Published (`origin/main`) | `3d98954` | `52526088138` (`success`) |
| P1-5 — Quarantine replay & resolution | Published (`origin/main`) | `2123894` | `52544255582` (`success`) |
| P2-1 — Automated dimension sync & `dim_date` loader | Published (`origin/main`) | `f6c5436` | `52552505542` (`success`) |
| P2-2 — Set-based `fact_sales` SQL transformation | Implemented locally (pending commit) | — | — |

### P1-5 Implementation Decisions

- **No schema migration required:** Reuses existing `pipeline_quarantine` columns (`quarantine_id`, `source`, `raw_record`, `batch_id`, `status IN ('PENDING', 'RESOLVED', 'IGNORED')`).
- **Shared repository helpers (`batch/ops_repo.py`):** Added `list_quarantine_records` (bounded `LIMIT`), `get_quarantine_record` (optional `FOR UPDATE`), and `update_quarantine_status` (transitions `PENDING -> RESOLVED | IGNORED` without touching `raw_record`, `failure_reason`, `failure_type`, or `batch_id`).
- **Replay CLI (`batch/replay_quarantine.py`):** Supports `--list`, `--ignore <id>`, and `--replay <id>` (with optional `--payload <json_file>` override and `--dry-run`). Routes `customer_batch` and `order_batch` through existing validators and loader record helpers inside a single transaction with `SELECT ... FOR UPDATE` and a static savepoint. `fact_sales_batch` is intentionally excluded from direct payload replay (rebuild from OLTP via `batch.load_fact_sales`).
- **Usage examples:**
  - `python -m batch.replay_quarantine --list --source order_batch --limit 20`
  - `python -m batch.replay_quarantine --ignore 42`
  - `python -m batch.replay_quarantine --replay 42 --payload corrected.json --dry-run`
  - `python -m batch.replay_quarantine --replay 42 --payload corrected.json`

### P1-4 Implementation Decisions

- **Synthetic generator (`batch/generator.py`):** Deterministic `random.Random(seed)` generator producing `customers.csv` and `orders.json` matching existing reader contracts and `sql/seed.sql` reference product/store IDs (`1, 4, 5, 6` and `1, 2, 3`). Supports `--output-dir`, `--customers`, `--orders`, `--seed`, `--starting-order-id`, `--invalid-rate`, and explicit `--overwrite` (refuses to overwrite existing files by default).
- **Parameterized loader CLIs:** Added lightweight `argparse` `build_parser()` / `main(argv=None) -> int` entry points to `batch/load_customers.py` (`--input`, `--batch-id`), `batch/load_orders.py` (`--input`, `--batch-id`), and `batch/load_fact_sales.py` (`--batch-id`), replacing hardcoded batch IDs. Invalid empty `--batch-id` or missing `--input` returns exit code `2` before opening a DB connection.
- **Usage examples:**
  - `python -m batch.generator --output-dir data/generated --customers 10 --orders 20 --seed 42 --invalid-rate 0.1`
  - `python -m batch.load_customers --input data/generated/customers.csv --batch-id CUST-001`
  - `python -m batch.load_orders --input data/generated/orders.json --batch-id ORD-001`
  - `python -m batch.load_fact_sales --batch-id FACT-001`

### P1-3 Implementation Decisions

- **`batch/order_validators.py`:** Added `_is_positive_int()` (explicitly rejecting `bool`), required positive integer `order_id`, and added `_parse_decimal()` using `Decimal` with `is_finite()` and boolean rejection so invalid `order_total` values emit only `"order_total is invalid"` without a spurious mismatch error.
- **Email normalization:** Added `normalize_email()` in `batch/customer_validators.py` and applied it in `customer_readers.py`, `customer_validators.py`, and `load_customers.py:load_valid_customer()` so `None`, `""`, and whitespace-only emails persist as SQL `NULL`.
- **Static `SAVEPOINT`:** Replaced `f"order_{order['order_id']}_savepoint"` in `batch/load_orders.py` with the constant `SAVEPOINT_NAME = "order_record"`.
- **CI note:** Remote GitHub Actions CI passed for `5db2b0a` (`52461860920`), `92aaa71` (`52464844407`), and `40b8eeb` (`52466415049`).

### P1-2 Implementation Decisions

- **Centralized module:** `batch/ops_repo.py` exposes `batch_already_completed`, `start_batch`, `complete_batch`, `fail_batch`, `record_batch_failure`, and `quarantine_record`.
- **Pipeline scoping:** `batch_already_completed` accepts optional `pipeline_name` so completed batches from one pipeline cannot collide conceptually with another.
- **State protection:** `complete_batch` and `fail_batch` update only `WHERE status = 'STARTED'`, so `COMPLETED` rows are never overwritten.
- **Failure persistence:** After rolling back an aborted batch transaction, loaders invoke `record_batch_failure()` which commits a `FAILED` row (upsert guarding `status = 'STARTED'`) in a short separate transaction on the same connection. Errors during failure recording are logged and swallowed so the original exception is preserved.
- **Quarantine conflict policy:** `quarantine_record` uses `ON CONFLICT (source, batch_id, source_record_id) DO NOTHING` and returns `bool` (`cursor.rowcount == 1`), preserving existing diagnostic reasons. Note: PostgreSQL treats `NULL` `source_record_id` values as distinct, so `customer_batch` duplicate quarantine rows with `source_record_id=None` remain unaffected until a deterministic record identifier is added in a later task.
- **Loader integration:** `load_customers.py`, `load_orders.py`, and `load_fact_sales.py` all delegate batch/quarantine SQL to `batch/ops_repo.py` while keeping business logic, validation, and transaction boundaries intact. `load_customers.py` now passes `records_skipped=0` consistently.

---

## 1. Baseline Confirmation

P0 is complete and published on `origin/main`:

- **P0-1 (`4334b06`):** Reproducible PostgreSQL 17 schema (`sql/schema.sql`), reference seeds (`sql/seed.sql`), reconciled `warehouse/fact_sales.sql` (`order_item_id` + `fact_sales_order_item_unique`), and Compose port isolation (`${STREAMFORGE_HOST_PORT:-5433}:5432` + `pg_isready` health check).
- **P0-2 (`c106de7`):** `pyproject.toml`, explicit `batch.*` package imports, verified wheel build and isolated install.
- **P0-3 (`ed5c264`):** Versioned SQL baseline migration (`sql/migrations/001_initial_schema.sql`) and transactional runner (`batch/migrate.py`).
- **P0-4 (`5db2b0a`):** `pytest` (`tests/unit/`, `tests/integration/` with test-DB identity guard), Ruff, mypy, `.gitignore` cache rules, and GitHub Actions CI workflow (`.github/workflows/ci.yml`).

### What P1 Still Needs to Address (Confirmed Current Defects)

- `batch/connection.py` has no env validation, no connection/statement timeouts, and no bounded connection retry/backoff.
- All three loaders (`load_customers.py`, `load_orders.py`, `load_fact_sales.py`) use bare `print()` statements instead of structured logging.
- Batch/quarantine SQL helpers (`batch_already_completed`, `start_batch`, `complete_batch`, `fail_batch`, `quarantine_record`/`quarantine_order`) are duplicated with drift across all three loaders; `fail_batch` in `load_orders.py` is dead code, and rollbacks erase `STARTED` rows.
- `batch/load_customers.py` omits `records_skipped`, passes `source_record_id=None`, lacks `ON CONFLICT` in quarantine inserts, and inserts blank emails as `""` instead of `NULL`.
- `batch/load_orders.py` interpolates unvalidated `order['order_id']` directly into `SAVEPOINT order_{order['order_id']}_savepoint`.
- `batch/order_validators.py` accepts missing/invalid `order_id`, accepts `bool` values as `int`, and appends a spurious total-mismatch error on non-numeric `order_total`.
- `batch/generator.py` and `batch/pipeline.py` are still `0 B` placeholders; loaders hardcode `BATCH-009`, `ORDER-BATCH-001`, and `FACT-BATCH-001`.
- No CLI or workflow exists to inspect, resolve, or replay the `PENDING` records in `pipeline_quarantine`.

---

## 2. Task-by-Task Plan (P1-1 through P1-5)

### P1-1 — Shared DB Helper, Structured Logging, Timeouts & Retry

| Area | Details |
|---|---|
| **Current state** | `batch/connection.py` calls `load_dotenv()` and forwards raw `os.getenv(...)` values to `psycopg.connect()` with no validation, timeouts, or retries. Loaders use `print()`. |
| **Gap analysis** | Missing env vars fail with opaque driver errors; hung DBs can block indefinitely; transient startup/network blips abort immediately; no structured logging exists. |
| **Relevant files** | `batch/connection.py`, `batch/logging_config.py` (new), `batch/load_customers.py`, `batch/load_orders.py`, `batch/load_fact_sales.py`, `.env.example`, `tests/unit/test_connection.py` (new), `tests/unit/test_logging_config.py` (new). |
| **Dependencies** | None (first P1 task). |
| **Implementation approach** | Validate `POSTGRES_*` + optional timeout/retry env vars into a typed `DatabaseConfig` dataclass (never logging passwords). Pass `connect_timeout` and PostgreSQL `options="-c statement_timeout=<ms>"` to `psycopg.connect()`. Retry only transient connection-establishment failures (e.g., `ConnectionTimeout`, `OperationalError` with transient SQLSTATE `08xxx`/`57P03`/`53300`) with bounded exponential backoff. Never retry SQL statements or transactions. Add stdlib `logging` helper avoiding duplicate handlers. Replace operational `print()` calls in the three loaders with logger calls. |
| **Data integrity** | Zero schema changes; connection-only retries cannot duplicate writes. Existing transaction boundaries stay untouched. |
| **Testing** | Unit tests for config validation, credential redaction, timeout propagation, transient retry + backoff, retry exhaustion, non-retryable auth errors, logging idempotency; existing integration tests remain green. |
| **Acceptance criteria** | Invalid/missing env vars fail clearly without leaking passwords; transient connection failures retry with bounded backoff; non-transient errors fail immediately; structured logs emitted without duplicate handlers; all unit/integration tests pass. |
| **Complexity** | Small |
| **Risks** | Over-broad retry classification could hide misconfiguration (mitigated by explicit SQLSTATE allowlist and excluding auth/config errors). |

---

### P1-2 — Shared Batch & Quarantine Repository

| Area | Details |
|---|---|
| **Current state** | Each loader re-implements `batch_already_completed`, `start_batch`, `complete_batch`, and quarantine inserts independently. `load_orders.py` defines an unused `fail_batch`. |
| **Gap analysis** | Inconsistent `records_skipped` handling (`load_customers.py` omits it), inconsistent `ON CONFLICT` behavior in quarantine inserts, and unhandled exceptions roll back `STARTED` rows so no `FAILED` audit row persists. |
| **Relevant files** | `batch/ops_repo.py` (new), `batch/load_customers.py`, `batch/load_orders.py`, `batch/load_fact_sales.py`, `tests/integration/test_ops_repo_integration.py` (new). |
| **Dependencies** | P1-1 (uses shared connection helper and structured logging). |
| **Implementation approach** | Extract shared `batch_already_completed`, `start_batch`, `complete_batch`, `fail_batch`, and `quarantine_record` helpers into `batch/ops_repo.py`. Record `FAILED` status cleanly via a separate short transaction (or post-rollback update) so failures persist without corrupting data rollbacks. Standardize `source_record_id` and `ON CONFLICT` handling. |
| **Data integrity** | Zero table DDL changes required (existing `pipeline_batches` already supports `STARTED`/`COMPLETED`/`FAILED` and `records_skipped`). |
| **Testing** | Integration tests covering duplicate batch skip, `STARTED -> COMPLETED`, `STARTED -> FAILED` persistence on forced exception, and quarantine conflict handling. |
| **Acceptance criteria** | All three loaders delegate batch/quarantine operations to `batch/ops_repo.py`; `FAILED` runs persist after rollback; duplicate completed batches skip idempotently. |
| **Complexity** | Medium |
| **Risks** | Opening a separate connection/tx in error paths must close cleanly even if the DB itself is down. |

---

### P1-3 — Validation Gaps & `SAVEPOINT` Safety

| Area | Details |
|---|---|
| **Current state** | `batch/order_validators.py` validates core order fields and `Decimal` totals. `batch/customer_validators.py` checks `customer_name` and optional email regex. |
| **Gap analysis** | Confirmed defects: (1) `order_id` is never validated, and `load_orders.py` interpolates it via `f"SAVEPOINT order_{order['order_id']}_savepoint"` (SQL syntax/injection risk); (2) `bool` passes `isinstance(x, int)` for IDs/quantities; (3) invalid non-numeric `order_total` triggers a spurious mismatch error; (4) blank customer emails stay `""` instead of `NULL`. |
| **Relevant files** | `batch/order_validators.py`, `batch/customer_validators.py`, `batch/customer_readers.py`, `batch/load_customers.py`, `batch/load_orders.py`, `tests/unit/test_validators.py`. |
| **Dependencies** | P1-1 (logging). Can run immediately after P1-2 (or `SAVEPOINT` fix earlier if processing untrusted inputs). |
| **Implementation approach** | Add explicit `order_id` positive-integer validation (`not isinstance(v, bool)`), helper `_is_positive_int(v)`, guard total comparison on successful `Decimal` parse, normalize blank customer emails to `None`, and replace dynamic `SAVEPOINT` names with a constant name (`SAVEPOINT order_savepoint`) since savepoints are scoped per loop iteration. Keep hand-written validators (Pydantic v2 is unnecessary at current complexity). |
| **Data integrity** | Prevents malformed `order_id` SQL errors and blank-email `UNIQUE` collisions (`NULL`s are distinct in PostgreSQL). |
| **Testing** | Unit tests for missing/string/SQL-injection `order_id`, `bool` IDs/quantities, non-numeric `order_total`, blank email -> `None`, plus regression tests for all existing valid/invalid cases. |
| **Acceptance criteria** | Zero dynamic SQL identifier interpolation remains in loaders; malformed inputs quarantine cleanly; valid records continue loading identically. |
| **Complexity** | Small–Medium |
| **Risks** | Changing existing `load_customers` blank-email behavior should be checked against downstream expectations (live DB already permits nullable `email`). |

---

### P1-4 — Parameterized CLI & Synthetic Data Generator

| Area | Details |
|---|---|
| **Current state** | `batch/generator.py` is `0 B`. Loaders hardcode `BATCH-009`, `ORDER-BATCH-001`, `FACT-BATCH-001` and fixed file paths in `if __name__ == "__main__":`. |
| **Gap analysis** | Cannot generate reproducible test/demo volumes or run loaders for arbitrary batches/files without editing source code. |
| **Relevant files** | `batch/generator.py`, `batch/load_customers.py`, `batch/load_orders.py`, `batch/load_fact_sales.py`, `tests/unit/test_generator.py` (new). |
| **Dependencies** | P1-1, P1-2, P1-3. |
| **Implementation approach** | Implement deterministic `batch/generator.py` using stdlib `random.Random(seed)` + `argparse` (`--seed`, `--customers`, `--orders`, `--defect-rate`, `--output-dir`). Add lightweight `argparse` CLIs (`--batch-id`, `--input`, `--run-date` where applicable) to the three loaders while preserving their Python function signatures. |
| **Data integrity** | Generator writes only to target output directory; loaders keep idempotency and batch tracking. |
| **Testing** | Unit tests confirming fixed-seed determinism, expected counts, controlled defect injection, and CLI argument parsing. |
| **Acceptance criteria** | Same seed produces byte-identical outputs; loaders run via `python -m batch.load_* --batch-id ... --input ...` with no hardcoded batch IDs required. |
| **Complexity** | Medium |
| **Risks** | Keep generated `product_id`/`store_id` aligned with seeded reference IDs (`1, 4, 5, 6` and `1, 2, 3`). |

---

### P1-5 — Quarantine Replay & Resolution

| Area | Details |
|---|---|
| **Current state** | `pipeline_quarantine` exists with `status IN ('PENDING', 'RESOLVED', 'IGNORED')`, `raw_record JSONB`, `failure_reason`, and `failure_type`. No CLI or workflow exists to inspect or resolve rows. |
| **Gap analysis** | Quarantined rows remain `PENDING` indefinitely. |
| **Relevant files** | `batch/replay_quarantine.py` (new), `batch/ops_repo.py`, `tests/integration/test_replay_integration.py` (new). |
| **Dependencies** | P1-2 (`ops_repo.py`), P1-3 (safe validation & savepoints). |
| **Implementation approach** | Provide a focused `argparse` CLI supporting `--list` (pending rows), `--ignore <id>`, and `--replay <id>` (re-validates and re-loads corrected payload via existing loader helper, then marks `RESOLVED` atomically). |
| **Data integrity** | Transitions status cleanly; idempotent loader checks prevent duplicates if replayed twice. |
| **Testing** | Integration tests: quarantine bad record -> ignore path -> replay corrected record -> verify `RESOLVED` and zero duplicates on repeat replay. |
| **Acceptance criteria** | Pending rows inspectable via CLI; corrected records load cleanly and move to `RESOLVED`; ignored rows move to `IGNORED`; re-running replay never duplicates rows. |
| **Complexity** | Medium |
| **Risks** | Ensure replay never runs unvalidated raw JSON directly against SQL without passing through validators first. |

---

## 3. Recommended Sequence & Dependencies

```text
P1-1 (Connection, Logging, Timeouts, Retry)
  ├──► P1-2 (Shared ops_repo: batch & quarantine)
  │       ├──► P1-5 (Quarantine replay & resolution)
  │       └──► P1-4 (CLI & deterministic generator)
  └──► P1-3 (Validation fixes & static SAVEPOINT)
          ├──► P1-4
          └──► P1-5
```

- **Default order:** `P1-1 → P1-2 → P1-3 → P1-4 → P1-5`.
- **Execution-safety priority note:** If untrusted order JSON will be loaded before P1-3, pull the 1-line `SAVEPOINT` fix (static name in `load_orders.py`) forward immediately.

---

## 4. Architecture Impact

P1 keeps StreamForge's existing local-first architecture intact:
- Python remains the ingestion and business-logic layer (`batch.*`).
- PostgreSQL 17 remains the sole persistent store with versioned SQL migrations (`sql/migrations/`).
- No new heavy runtime dependencies or external services are introduced.

---

## 5. Deferred Work (P2+)

Explicitly out of scope for P1:
- Automated dimension sync & SCD strategy (`P2-1`).
- dbt Core / set-based `fact_sales` rewrite & marts (`P2-2`, `P3-1`).
- Unified orchestrator (`batch/pipeline.py` CLI, Dagster/Airflow) (`P4`).
- Metrics dashboards / alerting (`P5`), analytics/ML consumption (`P6`), Dockerfile/deployment (`P7`).
- Kafka, Spark, Kubernetes, or cloud infrastructure.

---

## 6. P1 Completion Definition

P1 is complete when:
1. All loaders use shared validated connection config, timeouts, transient-only connection retries, and structured logging (`P1-1`).
2. All loaders share `batch/ops_repo.py` and persist `FAILED` batch statuses cleanly (`P1-2`).
3. Zero dynamic `SAVEPOINT` interpolation and zero known `order_validators.py` defects remain (`P1-3`).
4. Loaders accept CLI parameters and `batch/generator.py` produces deterministic synthetic batches (`P1-4`).
5. Quarantined records can be inspected, ignored, or replayed idempotently to `RESOLVED` (`P1-5`).
6. Ruff, mypy, unit tests, and isolated PostgreSQL 17 integration tests all pass.

---

## 7. P0 / P1 Milestone Closeout

### 7.1 P1-5 Publication

- **Commit:** `2123894f424e151baa49f3f57993b754b2709d75` (`feat(ingestion): add quarantine replay capability`)
- **Push:** Fast-forward `3d98954..2123894 main -> main`
- **GitHub Actions:** Workflow `CI`, run `52544255582`, job `quality-and-tests`, conclusion **`success`** (exact SHA `2123894f424e151baa49f3f57993b754b2709d75`).

### 7.2 Delivered Capabilities

- Reproducible PostgreSQL 17 initialization (`sql/schema.sql`, `sql/seed.sql`, `warehouse/fact_sales.sql`), Compose host-port isolation (`5433:5432`), and versioned SQL migrations (`sql/migrations/001_initial_schema.sql`, `batch/migrate.py`).
- Packaged `batch.*` layout (`pyproject.toml`), validated connection config with `connect_timeout` / `statement_timeout`, bounded transient-only connection retries, and idempotent stdlib structured logging (`batch/connection.py`, `batch/logging_config.py`).
- Centralized batch tracking and quarantine persistence (`batch/ops_repo.py`), with `STARTED -> FAILED` persistence after rollback and `ON CONFLICT DO NOTHING` diagnostic preservation.
- Hardened validation (`order_id` required, booleans rejected as ints, finite `Decimal` total checks, blank email -> SQL `NULL`) and static `SAVEPOINT` names.
- Deterministic synthetic retail data generator (`batch/generator.py`) and parameterized `argparse` CLIs across all three loaders.
- Quarantine inspection, ignoring, and single-record transactional replay (`batch/replay_quarantine.py`) with `SELECT ... FOR UPDATE`, static savepoint isolation, and preserved original diagnostics.
- Automated `pytest` suite (`119` unit + `14` PostgreSQL 17 integration = `133` tests), Ruff lint/format, mypy (`38` source files), and GitHub Actions CI.

### 7.3 Known Limitations

- Quarantine replay processes one record per invocation (`--replay <id>`).
- `fact_sales_batch` quarantine records are excluded from direct payload replay; fact rows must be rebuilt from authoritative OLTP orders via `batch.load_fact_sales`.
- PostgreSQL treats `NULL` values as distinct in `UNIQUE (source, batch_id, source_record_id)`, so `customer_batch` rows with `source_record_id=None` are not deduplicated by that constraint.
- `batch/load_fact_sales.py` uses row-by-row lookups and relies on pre-populated dimension rows (no automated `customers -> dim_customer` sync yet).
- Local `.env` still uses `POSTGRES_PORT=5432` until updated alongside recreating `streamforge-postgres` on `5433`.

### 7.4 Recommended P2 Starting Point

- **Recommended next task:** **`P2-1` — Automated dimension synchronization (`customers -> dim_customer`, `products -> dim_product`, `stores -> dim_store`, and `dim_date` coverage).**
- **Why first:** It unblocks true end-to-end `generator -> load_customers -> load_orders -> load_fact_sales` testing on a fresh database without manual SQL dimension inserts, and must precede `P2-2` (`fact_sales` transformation refactor / dbt evaluation).
- **In scope for P2-1:** Idempotent dimension sync preserving `dim_customer` sentinel `customer_key=0`, explicit SCD decision (Type 1 vs Type 2), and integration tests.
- **Out of scope for P2-1:** dbt migration, analytical marts (`P3`), orchestrator (`P4`), alerting (`P5`), analytics/ML consumption (`P6`), and containerizing the Python app (`P7`).

---

## 8. P2-1 Implementation Summary

- **Module:** `batch/load_dimensions.py` (`load_dimensions`, `sync_dim_customer`, `sync_dim_product`, `sync_dim_store`, `sync_dim_date`, `ensure_customer_sentinel`, and `argparse` CLI).
- **SCD strategy:** **SCD Type 1** for `dim_customer`, `dim_product`, and `dim_store` via `INSERT ... ON CONFLICT (natural_key) DO UPDATE ... WHERE (...) IS DISTINCT FROM (...) RETURNING (xmax = 0)`. Preserves surrogate keys on attribute updates and protects `dim_customer` sentinel `customer_key = 0` (`customer_id IS NULL`).
- **`dim_date` strategy:** Deterministic calendar loader matching `sql/seed.sql` ISO conventions (`YYYYMMDD` `date_key`, `ISODOW`, ISO `WEEK`). Defaults to distinct dates from `orders.order_timestamp`; also accepts `--start-date` / `--end-date`.
- **Transaction behavior:** Synchronizes requested dimension(s) inside a single transaction with rollback on error and structured summary logs (`examined`, `inserted`, `updated`, `unchanged`).
- **Schema changes:** None required (existing unique constraints on `customer_id`, `product_id`, `store_id`, and `date_key` already support safe upserts).
- **CLI usage:** `python -m batch.load_dimensions [--dimension {all,customer,product,store,date}] [--start-date YYYY-MM-DD --end-date YYYY-MM-DD]`.
- **Next roadmap task:** `P2-2` (`fact_sales` transformation refactor / dbt evaluation) — implemented below.

---

## 9. P2-2 Implementation Summary

- **Original N+1 diagnosis:** Legacy `batch/load_fact_sales.py` issued 1 query for completed orders, then per order: 1 `order_items` query, 3 dimension lookups (`customer`, `store`, `date`), and per item: 1 `dim_product` lookup + 1 `INSERT` (for `O` orders and `I` items, roughly `1 + 4O + 2I` round trips).
- **New set-based architecture:** `warehouse/transform_fact_sales.sql` executes a single `INSERT INTO fact_sales (...) SELECT ...` joining `orders`, `order_items`, `order_item_totals`, `dim_product`, `dim_store`, `dim_date`, and `LEFT JOIN dim_customer`. `batch/load_fact_sales.py` handles batch tracking (`ops_repo`), quarantining mismatched / missing-dimension completed orders via set-based SQL, executing the transform, and running `run_fact_sales_quality_checks()`.
- **dbt Core evaluation (not adopted now):**
  - *Dependencies:* Set-based SQL uses existing Python + `psycopg`; dbt Core adds `dbt-postgres` and a separate profile/project lifecycle.
  - *Transformation & Testing:* SQL checks + `pytest` integration tests cover `not_null`, `unique`, FK/orphan, status, and exact `Decimal` reconciliation cleanly today.
  - *Decision:* Keep set-based PostgreSQL SQL for P2-2; revisit dbt Core only if multi-model DAG lineage/docs become warranted later.
- **Explicit business rules:**
  - `COMPLETED` orders with line items and matching `order_total`: loaded (1 row per `order_item_id`, `ON CONFLICT (order_item_id) DO NOTHING`).
  - `COMPLETED` orders with 0 items: no fact row fabricated; counted as `zero_item_completed_orders` and surfaced via DQ (`zero_item_order_ids`).
  - `COMPLETED` orders with mismatched `order_total` or missing dimension keys: quarantined via `ops_repo.quarantine_record` (`FACT_VALIDATION_ERROR` / `REFERENCE_ERROR`).
  - `REFUNDED`, `CANCELLED`, and other statuses: excluded from `fact_sales` and counted in `status_summary` (no fabricated negative sales).
  - Walk-in orders (`customer_id IS NULL`): map to `dim_customer` sentinel `0`; non-null missing customers fail lookup and quarantine instead of silently mapping to `0`.
- **Next roadmap task:** `P2-3` (resolve existing dirty data / sequence drift) — implemented locally below.

---

## 10. P2-3 Implementation Summary

- **Root cause of sequence drift:** `batch/load_orders.py` inserted explicit `order_id` values using `OVERRIDING SYSTEM VALUE` without advancing the identity sequence (`public.orders_order_id_seq`). Read-only inspection of the persistent StreamForge database confirmed `max_order_id = 1003` (`order_count = 8`) while `orders_order_id_seq` remained at `last_value = 7, is_called = true`.
- **Chosen approach:** Preserve deterministic explicit `order_id` insertion (required by the existing ingestion contract, synthetic dataset, `replay_quarantine.py`, and idempotent `order_already_loaded()` checks) and add `sync_order_id_sequence(connection)` in `batch/load_orders.py`.
- **Sequence synchronization semantics:**
  - Resolves the actual sequence dynamically via `pg_get_serial_sequence('orders', 'order_id')` and `pg_class`/`pg_namespace` (no hardcoded sequence name).
  - Acquires a lightweight transaction-scoped advisory lock (`pg_advisory_xact_lock(hashtext(seq_regclass))`) to serialize concurrent sequence checks without blocking readers.
  - Compares `COALESCE(MAX(order_id), 0)` with the sequence's effective issued value (`last_value` if `is_called` else `last_value - 1`).
  - Calls `setval(seq_regclass::regclass, max_order_id, true)` only when `max_order_id > 0` and the sequence lags behind `max_order_id`. Never moves the sequence backwards and leaves an empty table's unused sequence untouched.
  - Invoked only when `records_processed > 0`, right before `complete_batch()` and `connection.commit()`. Because `setval` is non-transactional in PostgreSQL, a post-sync rollback may leave a harmless ID gap without risking PK collisions.
- **Invalid and zero-item order handling:**
  - Preserved `batch/order_validators.py` contract requiring at least one line item (`items` cannot be empty/`None`).
  - Hardened `validate_order()` to reject non-dict entries inside `items` (e.g., `["not-an-object"]`, `[123]`, `[None]`) with `item N: item must be an object` instead of raising `AttributeError`.
  - Invalid/zero-item orders are quarantined as `VALIDATION_ERROR` with no order header or partial items inserted, while valid orders in the same batch continue to load and batch counts reconcile.
- **Historical anomalies deliberately preserved (unmodified in persistent DB):**
  - `order_id = 1`: `COMPLETED`, stored `order_total = 3200.00`, 3 items totaling `4100.00` (flagged/quarantined by P2-2 `fact_sales` reconciliation).
  - `order_id = 2, 3, 4`: `COMPLETED` with 0 line items (surfaced by P2-2 DQ `zero_item_order_ids`).
- **Known limitations:**
  - The persistent StreamForge database's sequence (`last_value = 7`) was **not** mutated during this task; the next explicit-ID load will automatically synchronize it, or a one-time operator sync can be run when authorized.
  - P2-3 is local-only until pushed and CI-verified.
- **Recommended next roadmap task:** `P3-1` (analytical marts / views on top of the star schema) — implemented locally below.

---

## 11. P3-1 Implementation Summary

- **Migration:** `sql/migrations/002_analytics_indexes_and_marts.sql` (applied transactionally and checksum-tracked via `batch/migrate.py`).
- **Ordinary views vs materialized views:** Implemented all three marts as **ordinary PostgreSQL SQL views** (no dbt Core, no duplicated storage, no refresh scheduling or stale-data risk). Materialized views remain unnecessary at current local-first scale.
- **Targeted secondary indexes (verified absent in `001_initial_schema.sql` and live DB):**
  - `idx_orders_status_order_timestamp` on `orders (status, order_timestamp)` — supports status filtering (`COMPLETED`) and timestamp/date joins in `fact_sales` loading and reconciliation.
  - `idx_order_items_order_id` on `order_items (order_id)` — supports fast joins and line-item aggregations per order.
  - `idx_fact_sales_date_store_product` on `fact_sales (date_key, store_key, product_key)` — supports date-range, store-level, and product-level analytical scans.
- **Analytical marts:**
  - `mart_daily_store_sales` (grain: one row per `(date_key, store_key)` with sales): `completed_revenue`, `completed_orders` (`COUNT(DISTINCT fs.order_id)`), `items_sold`, `fact_rows`, `avg_order_value` (divided by distinct orders, exact numeric), `registered_revenue`, `walk_in_revenue`, `registered_orders`, `walk_in_orders`.
  - `mart_product_performance` (grain: one row per `product_key` in `dim_product` via `LEFT JOIN`): `units_sold`, `revenue`, `distinct_orders`, `avg_selling_price`, `registered_revenue`, `walk_in_revenue`, `revenue_share_pct`. No fabricated cost/margin columns.
  - `mart_customer_rfm` (grain: one row per registered customer `customer_key <> 0` with sales): `reporting_date` (deterministic `MAX(dd.full_date)` from `fact_sales`, not `CURRENT_DATE`), `first_purchase_date`, `last_purchase_date`, `recency_days`, `frequency` (distinct completed orders), `monetary_value`, `items_purchased`, `is_repeat_customer` (`frequency > 1`), `avg_order_value`. Walk-in sentinel `0` is excluded.
- **Known limitations:**
  - `002_analytics_indexes_and_marts.sql` has not been applied to the persistent StreamForge database (all verification used disposable PostgreSQL 17).
  - P3-1 is local-only until pushed and CI-verified.
- **Recommended next roadmap task:** `P4-1` (pipeline orchestration / unified CLI runner) — implemented locally below.

---

## 12. P4-1 Implementation Summary

- **Module:** `batch/pipeline.py` (`run_pipeline`, `PipelineStageError`, `main`, invoked via `python -m batch.pipeline`).
- **Design:** Lightweight Python orchestrator calling existing module functions directly (no subprocess shelling out, no Airflow/Dagster/Prefect/dbt, no new dependencies).
- **Execution order:**
  1. `generate` — `batch.generator.write_synthetic_dataset`
  2. `load_customers` — `read_customers_from_csv` + `load_customers` (`<prefix>-customers`)
  3. `sync_dimensions` — `load_dimensions(conn, dimension="all")`
  4. `load_orders` — `read_orders_from_json` + `load_orders` (`<prefix>-orders`, includes P2-3 sequence sync)
  5. `load_fact_sales` — `load_fact_sales` (`<prefix>-fact-sales`, set-based SQL transform)
  6. `quality_checks` — `run_fact_sales_quality_checks(conn)` (reconciled, `null_violations`, `duplicate_order_items`, `orphan_fk_rows`, `ineligible_status_rows`)
- **Failure & rerun semantics:**
  - Each loader keeps its existing transaction boundaries, batch lifecycle, and quarantine behavior.
  - Any stage or final DQ failure raises `PipelineStageError`, stops subsequent stages immediately, prints the failing stage to `stderr`, and exits `1` (empty `--batch-prefix` exits `2`).
  - Reusing a completed `--batch-prefix` skips already-completed batches cleanly via existing loader idempotency and still runs final DQ checks.
- **Known limitations:**
  - All integration testing ran against disposable PostgreSQL 17 containers, not the persistent StreamForge database.
  - If a failure occurs mid-pipeline, earlier completed stages remain committed (by design — no giant single transaction or destructive rollback); re-running with the same prefix skips completed batches and resumes.
  - P4-1 is local-only until pushed and CI-verified.
- **Recommended next roadmap task:** Optional `P4-2` (operational runbook / Makefile or Docker Compose app profile) or `P5-1` (alerting/DQ summary export) — **not started**.
