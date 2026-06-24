# AI-Powered Agentic Self-Healing Data Platform — Overview

## What This Platform Does

This platform ingests synthetic healthcare data (Synthea), automatically detects and heals data quality issues, manages a multi-tier Iceberg lakehouse, and provides an AI copilot for natural-language data querying — all orchestrated by Apache Airflow and observable through a Streamlit UI.

## Technology Stack

| Layer | Technology | Purpose |
|---|---|---|
| Orchestration | Apache Airflow 3.2.2 (CeleryExecutor) | DAG scheduling, task execution |
| Data Warehouse | PostgreSQL 16 + pgvector | Synthea tables, pipeline metadata, embeddings |
| Lakehouse | Apache Iceberg on MinIO | Bronze → Silver → Gold tables |
| Catalog | Apache Nessie (JDBC/Postgres backend) | Git-like branch versioning for Iceberg |
| Table Optimization | Apache Amoro AMS 0.8.1 | Iceberg compaction, expiry, snapshot cleanup |
| Compute | Spark-Iceberg (tabulario/spark-iceberg) | Lakehouse ETL pipeline |
| LLM | Qwen3.5 9B via Ollama (local, Mac host) | SQL generation, AI copilot answers |
| Embeddings | nomic-embed-text (768-dim, via Ollama) | RAG vector search |
| UI | Streamlit 8 pages on port 8501 | Dashboard, copilot, monitoring, governance |
| Lineage | Marquez REST API + OpenLineage | Job and dataset lineage tracking |
| Notifications | Mailpit (local SMTP) | Email alerts for WARNING/FAILED events |

## Data Flow

```
Synthea CSV files (include/data/synthea/input/<batch_id>/)
        │
        ▼ [Airflow: load_tables task]
PostgreSQL synthea.* tables (raw)
        │
        ▼ [DQ Engine: spark/dq/]
Data Quality Rules evaluated per table
        │
        ├─ PASS → synthea.* (clean records)
        └─ FAIL → include/data/synthea/quarantine/<batch_id>/
                  pipeline.quarantine (DB log)
        │
        ▼ [Self-Healing Engine: spark/healing/]
Root Cause Analysis → Strategy Selection → Recovery Execution
        │
        ▼ [Marts: spark/marts/]
marts.patient_demographic_summary
marts.condition_summary
marts.condition_age_summary
marts.cost_by_condition_age
        │
        ▼ [Lakehouse: spark/lakehouse/]
Iceberg Bronze → Silver → Gold (on MinIO via Nessie catalog)
```

## Key Design Principles

1. **Population Analytics Only** — The AI copilot never exposes individual patient records. All SQL queries target aggregate mart tables.
2. **Self-Healing by Default** — The platform attempts auto-repair before quarantine. Quarantine is the last resort.
3. **Human-in-the-Loop for CRITICAL** — Actions scored CRITICAL by the governance risk scorer require human approval before execution.
4. **Reproducible Data** — Nessie branches (main/dev/qa/prod) provide Git-like versioning of the Iceberg lakehouse.

## Services and Ports

| Service | Port | Purpose |
|---|---|---|
| Streamlit UI | 8501 | Main user interface |
| Airflow Web | 8080 | DAG management |
| PostgreSQL | 5432 | Primary database |
| MinIO | 9000/9001 | Object storage for Iceberg |
| Nessie | 19120 | Iceberg catalog API |
| Amoro AMS | 1630 | Table optimization UI |
| Marquez | 5050 | Data lineage UI |
| Mailpit | 8025 | Email notification preview |
| Ollama | 11434 | LLM inference (Mac host) |
