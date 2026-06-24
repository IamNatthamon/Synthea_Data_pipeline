# Scripts — CLI Entry Points & Data Utilities

Run all commands from the **project root** (`Self-Healing-Synthea-pipeline/`).

---

## Platform Operations

### Seed SQL Copilot Examples
Loads question-SQL pairs into `pipeline.sql_examples` for the AI Copilot.
```bash
python spark/seed_examples.py
```

### Seed Data Catalog
Populates `catalog.datasets`, `catalog.columns`, and `catalog.glossary`.
```bash
python -m spark.catalog.seeder
```

### Reindex All RAG Sources
Re-embeds all 7 knowledge sources into `pipeline.embeddings` (safe to rerun).
```bash
python -m spark.rag.reindexer
```

### Refresh Pipeline Health
Computes a fresh health record from current `spark_quality` + `data_drift` data.
Does not require a Spark session.
```bash
python -m spark.monitoring.refresh_health
```

### Nessie Branch Setup & Promotion
Creates dev/qa/prod branches and runs dev→qa→prod merge.
```bash
python spark/nessie_workflow.py
```

---

## Data Batch Generators

### Generate batch_002_dirty (original dirty batch)
Creates a manually corrupted version of batch_001.
```bash
python scripts/make_batch_002_dirty.py
```

### Generate batch_corrupt (demo chaos batch — 128 corruptions)
Creates `include/data/synthea/input/batch_corrupt/` with 24 realistic corruption types.
Also writes `include/data/synthea/input/batch_corrupt/corruption_log.csv` for audit.
```bash
python scripts/gen_batch_corrupt.py
```

---

## Triggering Pipeline Runs

### Via Airflow REST API
```bash
# Trigger with a specific batch_id
curl -X POST http://localhost:8080/api/v2/dags/self_healing_synthea_basic/dagRuns \
  -H "Content-Type: application/json" -u admin:admin \
  -d '{"conf":{"batch_id":"batch_corrupt"}}'

# Check run status
curl http://localhost:8080/api/v2/dags/self_healing_synthea_basic/dagRuns \
  -u admin:admin | python -m json.tool | grep -E "dag_run_id|state"
```

### Standard Test Batches

| batch_id | Description |
|---|---|
| `batch_001` | Clean baseline — 1,171 patients, no corruptions |
| `batch_002_dirty` | Lightly corrupted — schema drift, nulls, duplicates |
| `batch_corrupt` | Demo batch — 128 corruptions, 24 scenario types |
| `batch_not_found` | Triggers the "batch not found" error path |
| `chaos_test_001` | Used by chaos engineering scenarios |

---

## Chaos Engineering

```bash
# Inject a single scenario (no DAG trigger)
python -c "
from chaos.simulators import inject_schema_drift
result = inject_schema_drift('chaos_test_001')
print(result)
"

# Full end-to-end chaos test with TTD/TTR measurement
python -c "
from chaos.runner import run_scenario
result = run_scenario('schema_drift', 'chaos_test_001', trigger_dag=True)
print(result)
"
```

Available scenarios: `schema_drift`, `null_explosion`, `duplicate_explosion`, `broken_lineage`, `pipeline_failure`

See `docs/chaos-engineering-guide.md` for details on each scenario.

---

## Reset After Chaos Testing

```bash
# Restore chaos_test_001 to clean state
cp include/data/synthea/input/batch_001/*.csv \
   include/data/synthea/input/chaos_test_001/
```
