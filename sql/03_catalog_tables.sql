-- Phase 12: Enterprise Metadata Platform
-- Check first: SELECT nspname FROM pg_namespace WHERE nspname = 'catalog';
-- If Airflow uses that name, rename to data_catalog below.

CREATE SCHEMA IF NOT EXISTS catalog;

CREATE TABLE IF NOT EXISTS catalog.datasets (
    dataset_id     UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name           TEXT NOT NULL UNIQUE,
    description    TEXT,
    owner          TEXT,
    tags           TEXT[],
    classification TEXT CHECK (classification IN ('PUBLIC','INTERNAL','CONFIDENTIAL','RESTRICTED')),
    sla_hours      INTEGER,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS catalog.columns (
    column_id   BIGSERIAL PRIMARY KEY,
    dataset_id  UUID NOT NULL REFERENCES catalog.datasets(dataset_id) ON DELETE CASCADE,
    column_name TEXT NOT NULL,
    data_type   TEXT,
    description TEXT,
    pii_flag    BOOLEAN NOT NULL DEFAULT FALSE,
    nullable    BOOLEAN NOT NULL DEFAULT TRUE,
    UNIQUE (dataset_id, column_name)
);

CREATE TABLE IF NOT EXISTS catalog.glossary (
    term_id    BIGSERIAL PRIMARY KEY,
    term       TEXT NOT NULL UNIQUE,
    definition TEXT NOT NULL,
    domain     TEXT,
    aliases    JSONB
);

CREATE TABLE IF NOT EXISTS catalog.contracts (
    contract_id    UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    dataset_id     UUID NOT NULL REFERENCES catalog.datasets(dataset_id),
    schema_version TEXT NOT NULL,
    quality_gates  JSONB,
    -- e.g. {"max_null_rate": 0.05, "max_quarantine_rate": 0.10}
    owner          TEXT,
    effective_date DATE NOT NULL,
    UNIQUE (dataset_id, schema_version)
);

CREATE TABLE IF NOT EXISTS catalog.schema_registry (
    registry_id     BIGSERIAL PRIMARY KEY,
    dataset_id      UUID NOT NULL REFERENCES catalog.datasets(dataset_id),
    schema_snapshot JSONB NOT NULL,
    version         TEXT NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (dataset_id, version)
);

CREATE INDEX IF NOT EXISTS idx_catalog_datasets_name ON catalog.datasets(name);
CREATE INDEX IF NOT EXISTS idx_catalog_columns_dataset ON catalog.columns(dataset_id);
CREATE INDEX IF NOT EXISTS idx_catalog_glossary_term ON catalog.glossary(term);
