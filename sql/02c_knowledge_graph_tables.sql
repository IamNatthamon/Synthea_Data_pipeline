-- Phase 11: Knowledge Graph — persist lineage graph in PostgreSQL
-- Nodes and edges are populated by spark/knowledge_graph/builder.py

CREATE TABLE IF NOT EXISTS pipeline.graph_nodes (
    node_id    TEXT PRIMARY KEY,
    -- Format: "dataset:synthea.patients", "job:self_healing_synthea_basic.load_tables"
    node_type  TEXT NOT NULL CHECK (node_type IN ('dataset','job','table','mart','pipeline')),
    label      TEXT NOT NULL,
    properties JSONB,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS pipeline.graph_edges (
    edge_id      BIGSERIAL PRIMARY KEY,
    source_id    TEXT NOT NULL REFERENCES pipeline.graph_nodes(node_id),
    target_id    TEXT NOT NULL REFERENCES pipeline.graph_nodes(node_id),
    relationship TEXT NOT NULL CHECK (relationship IN ('PRODUCES','CONSUMES','DEPENDS_ON','DERIVED_FROM')),
    properties   JSONB,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (source_id, target_id, relationship)
);

CREATE INDEX IF NOT EXISTS idx_graph_edges_source ON pipeline.graph_edges(source_id);
CREATE INDEX IF NOT EXISTS idx_graph_edges_target ON pipeline.graph_edges(target_id);
CREATE INDEX IF NOT EXISTS idx_graph_nodes_type ON pipeline.graph_nodes(node_type);
