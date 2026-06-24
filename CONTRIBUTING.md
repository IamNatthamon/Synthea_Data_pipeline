# Contributing

Thank you for your interest in the AI-Powered Self-Healing Data Platform.

## Before You Start

Open an issue before submitting large PRs. This project is a portfolio demonstration,
so changes should fit the existing architecture without introducing new dependencies.

## Setup

```bash
git clone https://github.com/your-username/self-healing-synthea-pipeline.git
bash scripts/setup.sh
```

See [scripts/README.md](scripts/README.md) for all CLI entry points.

## High-Value Contribution Areas

| Area | Description |
|---|---|
| **Screenshots** | Real Streamlit screenshots for [UI Preview](README.md#15-ui-preview) |
| **Linux testing** | Verify `setup.sh` works on Ubuntu; fix `host.docker.internal` for native Linux |
| **DQ rules** | Additional rules in `spark/dq/` (allergies, procedures, imaging tables) |
| **Healing strategies** | New strategies in `spark/healing/strategy_library.py` |
| **RAG docs** | Expand `docs/` with platform guides (indexed automatically by RAG) |
| **CI/CD** | GitHub Actions workflow running DQ rule unit tests |

## Testing Your Changes

```bash
# Test against clean batch (should pass all DQ rules)
curl -X POST http://localhost:8080/api/v2/dags/self_healing_synthea_basic/dagRuns \
  -u admin:admin -H "Content-Type: application/json" \
  -d '{"conf": {"batch_id": "batch_001"}}'

# Test against dirty batch (should trigger healing)
curl -X POST http://localhost:8080/api/v2/dags/self_healing_synthea_basic/dagRuns \
  -u admin:admin -H "Content-Type: application/json" \
  -d '{"conf": {"batch_id": "batch_corrupt"}}'
```

## Code Style

- Python 3.11
- No new external dependencies without discussion
- Lazy imports for PySpark and heavy modules (see `spark/agents/base_agent.py`)
- All DB writes through `spark/ai/db_pool.WriteConnection`, not raw psycopg2

## Import Rules

```python
# Non-DAG code: use db_pool
from spark.ai.db_pool import WriteConnection, ReadonlyConnection

# DAG tasks: use PostgresHook
from airflow.providers.postgres.hooks.postgres import PostgresHook
hook = PostgresHook(postgres_conn_id="postgres_pipeline")

# Absolute imports only
from spark.healing.orchestrator import HealingOrchestrator  # ✓
from ..healing.orchestrator import HealingOrchestrator       # ✗
```
