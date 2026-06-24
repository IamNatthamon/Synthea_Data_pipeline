-- Core schemas
CREATE SCHEMA IF NOT EXISTS pipeline;
CREATE SCHEMA IF NOT EXISTS synthea;


-- One row per pipeline run
CREATE TABLE IF NOT EXISTS pipeline.runs (
    id BIGSERIAL PRIMARY KEY,

    batch_id TEXT NOT NULL,
    dag_id TEXT NOT NULL,
    dag_run_id TEXT NOT NULL UNIQUE,

    status TEXT NOT NULL,
    total_tables INTEGER NOT NULL DEFAULT 0,

    total_rows BIGINT NOT NULL DEFAULT 0,
    success_rows BIGINT NOT NULL DEFAULT 0,
    healed_rows BIGINT NOT NULL DEFAULT 0,
    quarantined_rows BIGINT NOT NULL DEFAULT 0,

    success_rate NUMERIC(10, 6),
    healing_rate NUMERIC(10, 6),
    quarantine_rate NUMERIC(10, 6),

    summary_path TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);


-- One row per table quality result
CREATE TABLE IF NOT EXISTS pipeline.quality (
    id BIGSERIAL PRIMARY KEY,

    batch_id TEXT NOT NULL,
    dag_run_id TEXT NOT NULL,
    table_name TEXT NOT NULL,

    status TEXT NOT NULL,

    total_rows BIGINT NOT NULL DEFAULT 0,
    success_rows BIGINT NOT NULL DEFAULT 0,
    healed_rows BIGINT NOT NULL DEFAULT 0,
    quarantined_rows BIGINT NOT NULL DEFAULT 0,
    relationship_quarantined_rows BIGINT NOT NULL DEFAULT 0,

    success_rate NUMERIC(10, 6),
    healing_rate NUMERIC(10, 6),
    quarantine_rate NUMERIC(10, 6),

    source_file TEXT,
    repaired_path TEXT,
    quarantine_path TEXT,
    report_path TEXT,

    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    UNIQUE (dag_run_id, table_name)
);


-- Bad / unsafe records
CREATE TABLE IF NOT EXISTS pipeline.quarantine (
    id BIGSERIAL PRIMARY KEY,

    batch_id TEXT NOT NULL,
    dag_run_id TEXT NOT NULL,
    table_name TEXT NOT NULL,

    record_key TEXT,
    error_type TEXT NOT NULL,
    issue_detail TEXT,
    severity TEXT,
    action_taken TEXT,

    raw_record JSONB,
    source_file TEXT,

    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);


-- Indexes for common lookups
CREATE INDEX IF NOT EXISTS idx_runs_batch
ON pipeline.runs (batch_id);

CREATE INDEX IF NOT EXISTS idx_quality_batch_table
ON pipeline.quality (batch_id, table_name);

CREATE INDEX IF NOT EXISTS idx_quarantine_batch_table
ON pipeline.quarantine (batch_id, table_name);

CREATE INDEX IF NOT EXISTS idx_quarantine_error
ON pipeline.quarantine (error_type);