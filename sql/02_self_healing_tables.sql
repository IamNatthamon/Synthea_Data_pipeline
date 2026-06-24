-- Phase 8: Self-Healing Core tables
-- Run this once against the airflow database to enable the healing lifecycle.

-- Ensure dag_run_id is unique in pipeline.runs so incidents can reference it
CREATE UNIQUE INDEX IF NOT EXISTS idx_runs_dag_run_id_unique
    ON pipeline.runs(dag_run_id);

-- Incident lifecycle record — one row per error_type per batch
CREATE TABLE IF NOT EXISTS pipeline.incidents (
    incident_id         UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    batch_id            TEXT NOT NULL,
    dag_run_id          TEXT NOT NULL REFERENCES pipeline.runs(dag_run_id)
                            DEFERRABLE INITIALLY DEFERRED,
    table_name          TEXT NOT NULL,
    error_type          TEXT NOT NULL,
    severity            TEXT NOT NULL CHECK (severity IN ('LOW','MEDIUM','HIGH','CRITICAL')),
    root_cause          TEXT,
    evidence            JSONB,
    confidence_score    NUMERIC(5,4),
    strategy_applied    TEXT,
    outcome             TEXT CHECK (outcome IN ('SUCCESS','PARTIAL','FAILED','PENDING')),
    verification_result TEXT CHECK (verification_result IN ('VERIFIED','PARTIAL','FAILED')),
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    resolved_at         TIMESTAMPTZ
);

-- Strategy library — seeded by strategy_library.py, updated by learning_engine.py
CREATE TABLE IF NOT EXISTS pipeline.recovery_strategies (
    strategy_id      BIGSERIAL PRIMARY KEY,
    strategy_name    TEXT NOT NULL UNIQUE,
    error_type       TEXT NOT NULL,
    action_steps     JSONB NOT NULL,
    success_rate     NUMERIC(5,4) NOT NULL DEFAULT 0.5,
    attempt_count    INTEGER NOT NULL DEFAULT 0,
    confidence_score NUMERIC(5,4) NOT NULL DEFAULT 0.5,
    risk_level       TEXT NOT NULL CHECK (risk_level IN ('LOW','MEDIUM','HIGH','CRITICAL')),
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Per-action audit trail under each incident
CREATE TABLE IF NOT EXISTS pipeline.incident_actions (
    action_id           BIGSERIAL PRIMARY KEY,
    incident_id         UUID NOT NULL REFERENCES pipeline.incidents(incident_id),
    strategy_id         BIGINT REFERENCES pipeline.recovery_strategies(strategy_id),
    action_type         TEXT NOT NULL,
    action_detail       JSONB,
    status              TEXT NOT NULL CHECK (status IN ('PENDING','RUNNING','SUCCESS','FAILED','SKIPPED')),
    executed_at         TIMESTAMPTZ,
    verification_result TEXT CHECK (verification_result IN ('VERIFIED','PARTIAL','FAILED')),
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_incidents_batch
    ON pipeline.incidents(batch_id);
CREATE INDEX IF NOT EXISTS idx_incidents_error_type
    ON pipeline.incidents(error_type);
CREATE INDEX IF NOT EXISTS idx_incidents_outcome
    ON pipeline.incidents(outcome);
CREATE INDEX IF NOT EXISTS idx_incident_actions_incident
    ON pipeline.incident_actions(incident_id);
CREATE INDEX IF NOT EXISTS idx_recovery_strategies_error_type
    ON pipeline.recovery_strategies(error_type);
