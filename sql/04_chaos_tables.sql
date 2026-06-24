-- Phase 15: Chaos Engineering results table
CREATE TABLE IF NOT EXISTS pipeline.chaos_results (
    id           BIGSERIAL PRIMARY KEY,
    scenario     TEXT NOT NULL,
    batch_id     TEXT NOT NULL,
    injected_at  TIMESTAMPTZ NOT NULL,
    detected_at  TIMESTAMPTZ,
    recovered_at TIMESTAMPTZ,
    ttd_seconds  INTEGER,
    ttr_seconds  INTEGER,
    outcome      TEXT CHECK (outcome IN ('RECOVERED', 'PARTIAL', 'FAILED', 'PENDING')),
    notes        TEXT,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_chaos_results_scenario ON pipeline.chaos_results(scenario);
CREATE INDEX IF NOT EXISTS idx_chaos_results_batch ON pipeline.chaos_results(batch_id);
