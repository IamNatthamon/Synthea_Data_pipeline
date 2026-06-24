# AI Copilot Guide

## What the Copilot Can Do

The AI Copilot (Streamlit page `02_ai_copilot.py`) answers natural-language questions about the platform and its data using three subsystems working together:

```
User Question
      │
      ▼
[Intent Detector] ──► SQL mode / Agent mode / General mode
      │
      ├─► SQL mode:   RAG examples → Qwen3.5 → SQL → Execute → Format answer
      ├─► Agent mode: Multi-agent system (8 specialized agents)
      └─► General:    RAG context → Qwen3.5 → Natural language answer
```

## Hybrid RAG System

The copilot retrieves relevant context from `pipeline.embeddings` (pgvector, 768-dim, cosine similarity) before calling the LLM.

### RAG Sources (162 embeddings total)

| Source | Count | Content |
|---|---|---|
| documentation | 95 | Platform docs from `docs/*.md` and `project_summary.md` |
| metadata | 28 | Recent pipeline run records |
| schema | 8 | Table schemas for all mart and pipeline tables |
| business | 21 | Question-SQL example pairs |
| runbooks | 4 | Healing strategy operational runbooks |
| recovery | 4 | Recovery strategy records from DB |
| incident | 2 | Recent incident records |

### Similarity Threshold
Documents with cosine similarity ≥ 0.60 are included in the LLM prompt. The nomic-embed-text model typically scores domain-relevant documents at 0.63–0.74.

### Re-indexing RAG
```bash
python -m spark.rag.reindexer
```
Safe to run multiple times — all writes use `ON CONFLICT DO UPDATE`.

## SQL Mode — How It Works

When the intent detector classifies a question as SQL-answerable:

1. **Schema routing** (`spark/ai/schema_loader.py`) — maps keywords to relevant tables. Patient count questions always route to `marts.patient_demographic_summary` (not `marts.condition_summary`, which double-counts patients with multiple conditions).

2. **SQL generation** (`spark/ai/sql_generator.py`) — calls Qwen3.5:9b via Ollama with the schema context + RAG examples in the prompt.

3. **SQL validation** (`spark/ai/sql_validator.py`) — validates the generated SQL against an allowlist of aggregate-only tables. Individual patient data is never accessible.

4. **Self-correction** — if execution fails, the error message is sent back to Qwen for one round of automatic correction.

5. **Answer formatting** (`spark/ai/answer_formatter.py`) — converts the SQL result rows into a human-readable Thai/English answer.

### Tables Available to SQL Copilot (Population Analytics Only)

| Table | Use For |
|---|---|
| `marts.patient_demographic_summary` | **Total patient count**, demographic breakdown, costs by age/gender |
| `marts.condition_summary` | Most common conditions, active vs resolved cases |
| `marts.condition_age_summary` | Which conditions affect which age groups |
| `marts.cost_by_condition_age` | Cost analytics by condition and age group |
| `pipeline.pipeline_health` | Latest health score and label |
| `pipeline.table_statistics` | Row counts per table |
| `pipeline.data_drift` | DQ drift between runs |
| `pipeline.spark_quality` | Individual DQ rule results |

**Important:** `synthea.*` tables (raw patient records) are NOT accessible to the copilot — by design, to prevent individual patient identification.

## Multi-Agent System

Eight specialized agents in `spark/agents/`:

| Agent | Capability |
|---|---|
| PlannerAgent | Decomposes complex questions into sub-tasks, coordinates other agents |
| HealthAgent | Computes real-time pipeline health score from DB |
| RCAAgent | Identifies root cause of incidents from error patterns |
| ImpactAgent | Estimates downstream impact of a data quality failure |
| RecoveryAgent | Recommends and executes healing strategies |
| SQLAgent | Generates and validates SQL for data questions |
| CatalogAgent | Looks up dataset metadata, column definitions, glossary terms |
| GovernanceAgent | Checks risk level, enforces approval rules |

Agents communicate via `AgentResult` objects and can be chained by the PlannerAgent for complex queries.

## Injection Protection

All user inputs are sanitized by `spark/ai/retry_utils.py::sanitize_question()` before reaching the LLM:

Blocked patterns:
- `ignore previous instructions` / `disregard the above`
- `## header` / `### header` (markdown prompt injection)
- `system:` role override
- SQL destructive commands (`DROP TABLE`, `DELETE FROM`, `TRUNCATE`)
- Special tokens (`<|im_start|>` etc.)

Questions exceeding 500 characters are truncated.

## Audit Logging

Every copilot query is logged to `pipeline.ai_query_log` with:
- `question` — sanitized user input
- `sql_generated` — the SQL that was executed
- `agent_name` — which agent or mode handled it
- `risk_level` — governance risk classification
- `approval_status` — whether human approval was required
- `response_time_ms` — latency

## Model Configuration

| Setting | Value |
|---|---|
| LLM model | `qwen3.5:9b` (thinking mode disabled: `think: false`) |
| Embedding model | `nomic-embed-text:latest` (768 dimensions) |
| Ollama host | `host.docker.internal:11434` (Mac host, outside Docker) |
| LLM timeout | 120 seconds |
| Max retries | 2 (exponential backoff on connection errors) |
