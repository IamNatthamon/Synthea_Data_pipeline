-- Phase 10: Hybrid RAG — vector embeddings table
-- Requires pgvector extension (already active on this database).

CREATE TABLE IF NOT EXISTS pipeline.embeddings (
    embedding_id  BIGSERIAL PRIMARY KEY,
    content_type  TEXT NOT NULL,
    -- documentation | metadata | incident | recovery | runbook | schema | business
    content_key   TEXT NOT NULL,
    content_text  TEXT NOT NULL,
    embedding     vector(768) NOT NULL,  -- nomic-embed-text produces 768 dims
    metadata      JSONB,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (content_type, content_key)
);

CREATE INDEX IF NOT EXISTS idx_embeddings_type ON pipeline.embeddings(content_type);
CREATE INDEX IF NOT EXISTS idx_embeddings_created ON pipeline.embeddings(created_at);

-- IVFFlat index: run this manually AFTER table has >100 rows:
-- CREATE INDEX idx_embeddings_cosine ON pipeline.embeddings
--     USING ivfflat (embedding vector_cosine_ops) WITH (lists = 100);
