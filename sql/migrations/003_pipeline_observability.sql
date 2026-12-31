-- P5-1: Database-backed pipeline observability and execution history.
--
-- Adds two additive tables (no modifications to existing tables or data):
--   1. pipeline_runs        — one row per unified `batch.pipeline` execution
--   2. pipeline_stage_runs  — one row per executed stage within a run
--
-- Executed transactionally by batch/migrate.py (no BEGIN/COMMIT here).

CREATE TABLE pipeline_runs (
    run_id UUID PRIMARY KEY,
    batch_prefix VARCHAR(100) NOT NULL,
    status VARCHAR(20) NOT NULL CHECK (
        status IN ('STARTED', 'RUNNING', 'SUCCEEDED', 'FAILED')
    ),
    started_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    completed_at TIMESTAMPTZ,
    duration_ms INT CHECK (duration_ms IS NULL OR duration_ms >= 0),
    exit_code INT,
    failure_stage VARCHAR(100),
    error_message TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE pipeline_stage_runs (
    stage_run_id INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id UUID NOT NULL,
    stage_name VARCHAR(100) NOT NULL,
    status VARCHAR(20) NOT NULL CHECK (
        status IN ('STARTED', 'SUCCEEDED', 'FAILED', 'SKIPPED')
    ),
    started_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    completed_at TIMESTAMPTZ,
    duration_ms INT CHECK (duration_ms IS NULL OR duration_ms >= 0),
    batch_id VARCHAR(100),
    records_received INT CHECK (records_received IS NULL OR records_received >= 0),
    records_processed INT CHECK (records_processed IS NULL OR records_processed >= 0),
    records_inserted INT CHECK (records_inserted IS NULL OR records_inserted >= 0),
    records_skipped INT CHECK (records_skipped IS NULL OR records_skipped >= 0),
    records_quarantined INT CHECK (
        records_quarantined IS NULL OR records_quarantined >= 0
    ),
    error_message TEXT,

    CONSTRAINT pipeline_stage_runs_run_fk
        FOREIGN KEY (run_id)
        REFERENCES pipeline_runs (run_id)
        ON DELETE CASCADE,

    CONSTRAINT pipeline_stage_runs_run_stage_unique
        UNIQUE (run_id, stage_name)
);

CREATE INDEX IF NOT EXISTS idx_pipeline_runs_started_at
    ON pipeline_runs (started_at DESC);

CREATE INDEX IF NOT EXISTS idx_pipeline_runs_batch_prefix
    ON pipeline_runs (batch_prefix);

CREATE INDEX IF NOT EXISTS idx_pipeline_stage_runs_run_id
    ON pipeline_stage_runs (run_id);
