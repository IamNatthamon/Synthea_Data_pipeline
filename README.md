# AI-Powered Agentic Self-Healing Data Platform

> **A data platform that detects, diagnoses, and repairs data quality failures autonomously — powered by a multi-agent AI system, hybrid RAG, and a full Iceberg lakehouse.**

![Python](https://img.shields.io/badge/Python-3.11-3776AB?logo=python&logoColor=white)
![Airflow](https://img.shields.io/badge/Airflow-3.2.2-017CEE?logo=apacheairflow&logoColor=white)
![Spark](https://img.shields.io/badge/Spark-3.5-E25A1C?logo=apachespark&logoColor=white)
![Iceberg](https://img.shields.io/badge/Iceberg-1.5-2E7D32?logo=apacheiceberg&logoColor=white)
![Postgres](https://img.shields.io/badge/PostgreSQL-16-4169E1?logo=postgresql&logoColor=white)
![License](https://img.shields.io/badge/License-MIT-brightgreen)
![Status](https://img.shields.io/badge/Status-Demo--Ready-blue)
![Dependencies](https://img.shields.io/badge/Paid%20Dependencies-0-success)

---

## Quick Start

**Requirements:** Docker Desktop (≥ 16 GB RAM), Ollama on host machine.

```bash
# Pull LLM models first (one-time, ~5 GB)
ollama pull nomic-embed-text && ollama pull qwen3.5:9b

# Start everything and seed data (~10 min first run)
bash scripts/setup.sh

# Open the UI
open http://localhost:8501
```

Then trigger the demo batch (128 pre-injected data quality failures):

```bash
curl -X POST http://localhost:8080/api/v2/dags/self_healing_synthea_basic/dagRuns \
  -u admin:admin -H "Content-Type: application/json" \
  -d '{"conf": {"batch_id": "batch_corrupt"}}'
```

See [Full Installation](#8-installation) for step-by-step details.

---

## Table of Contents

1. [Problem Statement](#1-problem-statement)
2. [Solution Overview](#2-solution-overview)
3. [Key Features](#3-key-features)
4. [Architecture](#4-architecture)
5. [Technology Stack](#5-technology-stack)
6. [Project Structure](#6-project-structure)
7. [Installation](#7-installation)
8. [Usage](#8-usage)
9. [Demo Scenarios](#9-demo-scenarios)
10. [Monitoring & Observability](#10-monitoring--observability)
11. [AI Capabilities](#11-ai-capabilities)
12. [Chaos Engineering](#12-chaos-engineering)
13. [Validation Results](#13-validation-results)
14. [Roadmap](#14-roadmap)
15. [UI Preview](#15-ui-preview)
16. [Lessons Learned](#16-lessons-learned)
17. [Known Limitations](#17-known-limitations)
18. [Contributing](#18-contributing)


---

## 1. Problem Statement

### The Real Cost of Bad Data in Healthcare Pipelines

Healthcare platforms ingest records from dozens of upstream systems — EHRs, lab systems, insurance claims, pharmacy feeds. Every system has different schema conventions, quality standards, and failure modes.

| Challenge | Operational Impact |
|---|---|
| Missing or null required fields | Downstream mart queries return silently wrong results |
| Schema changes in source systems | No automated detection — engineers find out from analysts |
| Duplicate records from ETL retries | Business decisions made on inflated patient counts |
| Referential integrity breaks cascade | Gold-layer dashboards show orphaned records with no context |
| Manual investigation of every DQ failure | On-call engineers spend hours on incident triage per pipeline run |
| No audit trail for data modifications | Compliance teams cannot trace why a record was changed |

**The core problem:** most data platforms detect failures but stop there. Engineers investigate manually, patch data manually, and document nothing. The next failure looks identical, and the cycle repeats.

---

## 2. Solution Overview

This platform treats data quality failures as **first-class incidents** with a full automated lifecycle:

- **Detect** — 26 DQ rules fire on every batch ingestion across 5 tables
- **Diagnose** — deterministic RCA engine classifies failure type and severity
- **Strategize** — learning strategy library selects best recovery approach by `success_rate × confidence_score`
- **Act** — healing executes; CRITICAL actions blocked until human approves
- **Verify** — post-healing DQ confirms whether quarantine rate improved
- **Learn** — Exponential Moving Average (α=0.3) updates each strategy's success rate

An **8-agent AI system** with **hybrid RAG** (206 embeddings, 7 knowledge sources) makes every component queryable in natural language. A **Streamlit UI** with 8 pages provides full operational visibility. Zero paid dependencies.

### vs. Alternative Approaches

| Approach | Limitation | How This Platform Differs |
|---|---|---|
| Great Expectations | Detects failures, does not heal | Full incident lifecycle: detect → RCA → strategy → verify → **learn** |
| Monte Carlo / Anomalo | SaaS, opaque healing logic, paid | Self-hosted, open-source, every decision auditable |
| dbt tests | Applies only to transformation layer | Covers raw CSV ingestion → warehouse → lakehouse → mart |
| Custom repair scripts | No audit trail, no rollback, no learning | EMA learning engine, 4-tier governance gate, PostgreSQL + Nessie rollback |
| Apache Griffin | Batch metrics only, no automated repair | Integrated multi-agent healing with human-in-the-loop for CRITICAL actions |

---

## 3. Key Features

| Feature | Description |
|---|---|
| **Self-Healing Pipeline** | 9-step incident lifecycle: detect → RCA → strategy → govern → execute → verify → rollback → learn |
| **Multi-Agent AI** | 8 specialized agents (Planner, Health, RCA, Impact, Recovery, SQL, Catalog, Governance) orchestrated by PlannerAgent |
| **Hybrid RAG** | pgvector (768-dim), 7 knowledge sources, 206 embeddings — augments every AI response with domain context |
| **Knowledge Graph** | Marquez lineage → PostgreSQL graph — BFS traversal reveals downstream impact of any data failure |
| **Text-to-SQL Copilot** | Natural-language queries over aggregate healthcare marts with self-correction and PHI guardrails |
| **Iceberg Lakehouse** | Bronze → Silver → Gold with incremental MERGE/UPSERT; 13 Iceberg tables on MinIO |
| **Nessie Versioning** | Git-like branch model: `main / dev / qa / prod` — JDBC-persisted, survives container restarts |
| **Amoro Optimization** | AMS 0.8.1 auto-compaction, snapshot expiry, orphan file cleanup for all 13 tables |
| **Enterprise Metadata** | 5-table catalog schema: datasets, columns, glossary, data contracts, schema registry |
| **Governance & Safety** | 4-tier risk scoring, human-in-the-loop approval gate, 13 prompt injection guard patterns |
| **Chaos Engineering** | 5 failure simulators with TTD/TTR measurement; results persisted in `pipeline.chaos_results` |
| **Observability** | Health score (DQ 60% + Drift 40%), 7 monitoring tables, email alerts via Mailpit |
| **Data Lineage** | Marquez + OpenLineage; 190 job nodes, 29 edges in knowledge graph |
| **8-Page Streamlit UI** | Dashboard, AI Copilot, Monitoring, Incident Center, Recovery Center, Catalog, Lineage, Approvals |

---

## 4. Architecture

### System Architecture

```mermaid
flowchart TD
    CSV["📁 Synthea CSV Batches\ninput/batch_id/"] --> LOADER["⚙️ Airflow DAG\nself_healing_synthea_basic"]

    LOADER --> DQ["🔍 DQ Engine\n26 rules × 5 tables"]
    DQ -->|pass| WH["🗄️ PostgreSQL Warehouse\nsynthea.* tables"]
    DQ -->|fail| QUAR["🚨 Quarantine\npipeline.quarantine"]

    QUAR --> HEALING["🔧 Self-Healing Core\nRCA → Strategy → Execute → Verify → Learn"]
    HEALING -->|approved| WH
    HEALING -->|CRITICAL| GATE["👤 Approval Gate\nStreamlit /08_approvals"]
    GATE --> HEALING

    WH --> MARTS["📊 Business Marts\npatient_demographic\ncondition_summary\ncost_by_condition_age"]
    WH --> SPARK["⚡ Spark\nBronze → Silver → Gold"]

    SPARK --> ICEBERG["🧊 Iceberg Lakehouse\nMinIO Object Storage"]
    ICEBERG --> NESSIE["🌿 Nessie Catalog\ndev / qa / prod branches"]
    NESSIE --> AMORO["🔄 Amoro AMS\nCompaction + Optimization"]

    MARTS --> MON["📈 Monitoring\nHealth Score · Drift · Volume"]
    WH --> KG["🕸️ Knowledge Graph\n190 nodes · 29 edges"]
    WH --> RAG["🧠 Hybrid RAG\npgvector 768-dim · 206 embeddings"]

    RAG --> AGENTS["🤖 8 AI Agents\nPlanner · Health · RCA · Impact\nRecovery · SQL · Catalog · Governance"]
    KG --> AGENTS
    AGENTS --> COPILOT["💬 AI Copilot\nText-to-SQL · Q&A · RCA"]

    COPILOT --> UI["🖥️ Streamlit :8501\n8 Pages"]
    MON --> UI
    MARTS --> UI

    style HEALING fill:#ff6b6b,color:#fff
    style AGENTS fill:#4ecdc4,color:#fff
    style COPILOT fill:#45b7d1,color:#fff
    style ICEBERG fill:#96ceb4,color:#333
    style UI fill:#ffeaa7,color:#333
```

### Self-Healing Lifecycle

```mermaid
sequenceDiagram
    participant DAG as Airflow DAG
    participant DQ as DQ Engine
    participant RCA as Root Cause Engine
    participant STRAT as Strategy Library
    participant GOV as Governance Gate
    participant EXEC as Executor
    participant VER as Verification Engine
    participant LEARN as Learning Engine

    DAG->>DQ: process batch_id
    DQ->>DQ: validate 5 tables × 26 rules
    DQ-->>DAG: quarantine_count records failed

    DAG->>RCA: analyze quarantine records
    RCA-->>DAG: error_type, severity, confidence_score

    DAG->>STRAT: select by (success_rate × confidence_score) DESC
    STRAT-->>DAG: best_strategy + action_steps

    loop each action_step
        DAG->>GOV: score_action(step, context)
        alt risk = CRITICAL
            GOV-->>DAG: blocked → write ai_suggestions
            Note over DAG: wait_for_approval sensor pauses (up to 1h)
        else risk ≤ HIGH
            DAG->>EXEC: execute action
            EXEC-->>DAG: action_result
        end
    end

    DAG->>VER: compare pre vs post quarantine_rate
    VER-->>DAG: VERIFIED | PARTIAL | FAILED

    DAG->>LEARN: update EMA (α=0.3): new = 0.3×outcome + 0.7×old
    LEARN-->>DAG: updated success_rate
```

---

## 5. Technology Stack

| Layer | Technology | Version | Purpose |
|---|---|---|---|
| **Orchestration** | Apache Airflow | 3.2.2 | DAG scheduling, CeleryExecutor |
| **Database** | PostgreSQL | 16 | Warehouse, metadata, vector store |
| **Vector Search** | pgvector | 0.7 | 768-dim cosine similarity |
| **Message Queue** | Redis | 7.2 | Celery task broker |
| **Object Storage** | MinIO | latest | Iceberg data files |
| **Table Format** | Apache Iceberg | 1.5 | ACID lakehouse, time-travel |
| **Catalog** | Apache Nessie | 0.99 | Git-like Iceberg versioning |
| **Compute** | Spark-Iceberg | 3.5 | Bronze → Silver → Gold ETL |
| **Table Optimization** | Apache Amoro AMS | 0.8.1 | Compaction, snapshot expiry |
| **Data Lineage** | Marquez + OpenLineage | latest | Job/dataset provenance |
| **LLM** | Qwen3.5 9B (Ollama) | local | SQL generation, NL answers |
| **Embeddings** | nomic-embed-text (Ollama) | 768-dim | RAG vector encoding |
| **UI** | Streamlit | latest | 8-page operational interface |
| **Visualization** | PyVis, Plotly | latest | Lineage graphs, charts |
| **Notifications** | Mailpit | latest | Local SMTP email testing |
| **Graph** | NetworkX | latest | BFS impact traversal |
| **Containers** | Docker Compose | v2 | Full-stack local deployment |

**Zero paid dependencies. 100% open-source.**

---

## 6. Project Structure

| Directory / File | Purpose |
|---|---|
| `docker-compose.yaml` | Airflow + PostgreSQL + Redis + Mailpit + Streamlit |
| `docker-compose.lakehouse.yaml` | Spark + Iceberg + Nessie + MinIO + Amoro + Marquez |
| `dags/` | Airflow DAGs: main pipeline + lineage builder |
| `sql/` | Ordered migrations `01_` → `04_` (apply once) |
| `spark/healing/` | Self-healing core: RCA, strategy, verify, rollback, EMA learning |
| `spark/agents/` | 8 specialized AI agents |
| `spark/rag/` | Hybrid RAG: embedder, indexer, retriever |
| `spark/knowledge_graph/` | Marquez lineage → BFS impact traversal |
| `spark/catalog/` | Enterprise metadata: datasets, columns, glossary, contracts |
| `spark/governance/` | Risk scoring and approval gate |
| `spark/ai/` | Copilot, SQL generator, prompt builder, injection guards |
| `spark/lakehouse/` | Bronze / Silver / Gold / incremental Iceberg writers |
| `spark/dq/` | 26 data quality rules across 5 tables |
| `spark/monitoring/` | Health score, drift detection, statistics |
| `spark/marts/` | 4 aggregate business mart builders |
| `ui/pages/` | 8 Streamlit pages (Dashboard → Approvals) |
| `chaos/` | 5 failure simulators + TTD/TTR runner |
| `scripts/` | `setup.sh`, batch generators, CLI entry points |
| `docs/` | Platform docs (also indexed by RAG) |
| `config/amoro/` | Amoro AMS config + Nessie extension JARs |
| `include/data/synthea/` | Input batches, quarantine files, repaired files, reports |

<details>
<summary>Full annotated project tree</summary>

```
Self-Healing-Synthea-pipeline/
│
├── docker-compose.yaml
├── docker-compose.lakehouse.yaml
│
├── dags/
│   ├── 01_self_healing.py           # Main DAG (self-healing + approval sensor)
│   └── 02_lineage_builder.py        # Knowledge graph refresh (every 30 min)
│
├── sql/
│   ├── 01_tables.sql
│   ├── 02_self_healing_tables.sql
│   ├── 02b_rag_tables.sql           # pipeline.embeddings (vector(768))
│   ├── 02c_knowledge_graph_tables.sql
│   ├── 03_catalog_tables.sql
│   └── 04_chaos_tables.sql
│
├── spark/
│   ├── main.py                      # Spark pipeline entry point
│   ├── lakehouse_main.py            # Iceberg Bronze→Silver→Gold
│   ├── seed_examples.py             # SQL copilot example seeder
│   │
│   ├── healing/
│   │   ├── orchestrator.py          # 9-step lifecycle
│   │   ├── root_cause_engine.py     # Deterministic RCA classifier
│   │   ├── strategy_library.py      # Strategy registry + seed defaults
│   │   ├── verification_engine.py   # VERIFIED / PARTIAL / FAILED
│   │   ├── rollback_engine.py       # PostgreSQL + Nessie rollback
│   │   └── learning_engine.py       # EMA update (α=0.3)
│   │
│   ├── agents/                      # 8 specialized agents
│   ├── rag/                         # Hybrid RAG (embedder, indexer, retriever)
│   ├── knowledge_graph/             # Marquez → BFS impact
│   ├── catalog/                     # Dataset registry, glossary, contracts
│   ├── governance/                  # Risk scorer + approval gate
│   ├── ai/                          # Copilot, SQL generator, injection guards
│   ├── lakehouse/                   # Bronze / Silver / Gold writers
│   ├── dq/                          # DQ rules per table
│   ├── monitoring/                  # Health, drift, statistics
│   ├── marts/                       # 4 aggregate mart builders
│   ├── jobs/                        # Spark read + transform (5 tables × 2)
│   └── utils/                       # Postgres config, Spark session
│
├── ui/
│   ├── app.py
│   └── pages/
│       ├── 01_dashboard.py
│       ├── 02_ai_copilot.py
│       ├── 03_monitoring.py
│       ├── 04_incident_center.py
│       ├── 05_recovery_center.py
│       ├── 06_catalog.py
│       ├── 07_lineage.py
│       └── 08_approvals.py
│
├── chaos/
│   ├── simulators.py                # 5 atomic failure injectors
│   └── runner.py                    # TTD/TTR measurement + DAG trigger
│
├── scripts/
│   ├── setup.sh                     # One-command setup
│   ├── gen_batch_corrupt.py         # 128-corruption demo batch generator
│   ├── make_batch_002_dirty.py      # Lightly corrupted batch generator
│   └── README.md                    # All CLI entry points
│
├── docs/
│   ├── platform-overview.md
│   ├── self-healing-workflow.md
│   ├── ai-copilot-guide.md
│   └── chaos-engineering-guide.md
│
└── config/amoro/
    ├── config.yaml
    └── jars/                        # Nessie extension JARs for Amoro
```
</details>

---

## 7. Installation

**Estimated time:** ~10 minutes (excluding model downloads ~5 GB)

### Prerequisites

| Requirement | Version | Notes |
|---|---|---|
| Docker Desktop | ≥ 4.25 | 16 GB RAM recommended; 8 GB minimum |
| Docker Compose | v2 | Included with Docker Desktop |
| Ollama | latest | [ollama.com/download](https://ollama.com/download) — runs on host |
| Python | 3.11 | For local CLI scripts only |
| Git | any | — |

> **Linux/Windows:** Replace `open` commands with `xdg-open` (Linux) or the URL directly (Windows). Ollama on Linux/Windows: `ollama serve` runs on `localhost:11434` — set `OLLAMA_HOST=host.docker.internal` in your `.env` if needed.

### Option A — Automated (Recommended)

```bash
git clone https://github.com/your-username/self-healing-synthea-pipeline.git
cd self-healing-synthea-pipeline

ollama pull nomic-embed-text
ollama pull qwen3.5:9b

bash scripts/setup.sh
```

### Option B — Manual (Step by Step)

**Step 1 — Clone**
```bash
git clone https://github.com/your-username/self-healing-synthea-pipeline.git
cd self-healing-synthea-pipeline
```

**Step 2 — Pull Ollama models**
```bash
ollama pull nomic-embed-text   # 768-dim embedding model
ollama pull qwen3.5:9b          # LLM for SQL generation and answers
```

**Step 3 — Start Airflow stack**
```bash
docker compose up airflow-init
docker compose up -d
```

Services: `airflow-apiserver`, `airflow-scheduler`, `airflow-worker`, `postgres`, `redis`, `mailpit`, `streamlit`

**Step 4 — Apply migrations**
```bash
PG=$(docker compose ps -q postgres)
for f in sql/01_tables.sql sql/02_self_healing_tables.sql \
          sql/02b_rag_tables.sql sql/02c_knowledge_graph_tables.sql \
          sql/03_catalog_tables.sql sql/04_chaos_tables.sql; do
  docker exec -i $PG psql -U airflow -d airflow < $f
done
```

**Step 5 — Start lakehouse stack**
```bash
docker compose -f docker-compose.lakehouse.yaml up -d
```

**Step 6 — Seed data**
```bash
python -m spark.catalog.seeder     # datasets + glossary
python spark/seed_examples.py      # SQL copilot examples
python -m spark.rag.reindexer      # 206 embeddings
python spark/nessie_workflow.py    # branches: main/dev/qa/prod
```

**Step 7 — Verify**

| Service | URL | Credentials |
|---|---|---|
| Streamlit UI | http://localhost:8501 | — |
| Airflow | http://localhost:8080 | admin / admin |
| MinIO Console | http://localhost:9001 | minioadmin / minioadmin |
| Amoro AMS | http://localhost:1630 | admin / admin |
| Marquez UI | http://localhost:3000 | — |
| Mailpit | http://localhost:8025 | — |
| Nessie API | http://localhost:19120 | — |

---

## 8. Usage

### Trigger the Pipeline

```bash
# Clean batch (baseline — no corruptions)
curl -X POST http://localhost:8080/api/v2/dags/self_healing_synthea_basic/dagRuns \
  -u admin:admin -H "Content-Type: application/json" \
  -d '{"conf": {"batch_id": "batch_001"}}'

# Demo batch — 128 pre-injected corruptions across 24 scenario types
curl -X POST http://localhost:8080/api/v2/dags/self_healing_synthea_basic/dagRuns \
  -u admin:admin -H "Content-Type: application/json" \
  -d '{"conf": {"batch_id": "batch_corrupt"}}'
```

### Run the Iceberg Lakehouse Pipeline

```bash
docker exec spark-iceberg bash -c \
  "PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip:/home/iceberg \
   python /home/iceberg/spark/lakehouse_main.py"
```

### AI Copilot Queries

```
How many patients are in the system?
What are the top 5 most common conditions?
What is the current pipeline health score?
Run a full health check
Investigate the root cause of the latest incident
What tables would be affected if synthea.patients had a data issue?
Which conditions affect patients aged 61–80 the most?
```

### Key Operational Commands

```bash
python -m spark.monitoring.refresh_health  # Refresh pipeline_health (no Spark needed)
python -m spark.rag.reindexer              # Reindex after adding docs
python scripts/gen_batch_corrupt.py        # Regenerate demo batch
python -m spark.catalog.seeder             # Re-seed catalog datasets
```

---

## 9. Demo Scenarios

### Scenario 1 — Missing Values Auto-Recovery

12 patients have no `FIRST` name; 10 have no `LAST` name.

DQ `check_required_fields` → `MISSING_VALUE` RCA → `REPROCESS_QUARANTINED` strategy → defaults filled (`"Unknown"`) → `VERIFIED`.

**Copilot:** *"What healing actions were taken on the last batch?"*

---

### Scenario 2 — Schema Drift Detection

Hospital system upgrade renames `GENDER` → `SEX` in export CSV.

```bash
python -c "
from chaos.simulators import inject_schema_drift
print(inject_schema_drift('chaos_test_001'))
"
# {'status': 'injected', 'scenario': 'schema_drift', 'column_renamed': 'GENDER→SEX'}
```

DQ flags unexpected column → `SCHEMA_DRIFT` incident → `SCHEMA_REPAIR` strategy → column renamed → values normalized to `M/F`.

---

### Scenario 3 — Referential Integrity Quarantine

`batch_corrupt` has 6 encounter records referencing non-existent patient IDs.

`check_referential_integrity` detects orphan encounters → `REFERENTIAL_INTEGRITY` RCA → `QUARANTINE_EXTEND` isolates orphans → clean records unaffected.

---

### Scenario 4 — AI Multi-Agent Root Cause Analysis

```
User: "Investigate the root cause of the latest incident"

Copilot (FULL_HEALING agent mode):
  PlannerAgent → RCAAgent → ImpactAgent → RecoveryAgent

Response:
  Root Cause    : orphan_record — encounters reference non-existent patients
  Strategy      : NESSIE_ROLLBACK (current success_rate=0.614 after 3 runs)
  Downstream    : synthea.encounters → marts.condition_summary (via joins)
  Impact        : 2 mart tables affected, Gold Iceberg layer stale
```

---

### Scenario 5 — CRITICAL Action Approval Flow

`broken_lineage` scenario triggers `NESSIE_ROLLBACK` which scores **CRITICAL**.

1. Governance gate blocks auto-execution
2. Pending row written to `pipeline.ai_suggestions`
3. Email notification in Mailpit (http://localhost:8025)
4. Streamlit → Approvals page shows blocked action
5. Click **Approve** → `wait_for_approval` sensor unblocks
6. Rollback executes; `pipeline.incident_actions` records the decision with timestamp

---

## 10. Monitoring & Observability

### Health Score Formula

```
Health Score = (DQ Score × 0.6) + (Drift Score × 0.4)

DQ Score    = passed_rules / total_rules × 100
Drift Score = non_critical_checks / total_drift_checks × 100
```

| Score | Label | Automated Response |
|---|---|---|
| ≥ 90 | ✅ HEALTHY | None |
| 70–89 | ⚠️ WARNING | Email notification + incident logged |
| < 70 | 🚨 CRITICAL | Healing triggered + email + approval gate if needed |

### Monitoring Tables

| Table | Refresh | Content |
|---|---|---|
| `pipeline.pipeline_health` | Per run + CLI | Health score, DQ score, drift score |
| `pipeline.table_statistics` | Per run | Row count, distinct count, null count |
| `pipeline.data_drift` | Per run | DQ failure delta between consecutive runs |
| `pipeline.distribution_drift` | Per run | Statistical distribution shifts |
| `pipeline.volume_trend` | Per run | Record volume change % |
| `pipeline.incidents` | On DQ failure | Full incident lifecycle with evidence JSON |
| `pipeline.chaos_results` | On chaos run | TTD/TTR metrics per scenario |

---

## 11. AI Capabilities

### Multi-Agent Architecture

```mermaid
flowchart TD
    USER["User Question"] --> PLANNER["🧠 PlannerAgent\nIntent detection · Task decomposition"]

    PLANNER --> HEALTH["❤️ HealthAgent"]
    PLANNER --> RCA["🔍 RCAAgent"]
    PLANNER --> IMPACT["📊 ImpactAgent"]
    PLANNER --> RECOVERY["🔧 RecoveryAgent"]
    PLANNER --> SQL["💾 SQLAgent"]
    PLANNER --> CATALOG["📚 CatalogAgent"]
    PLANNER --> GOV["🛡️ GovernanceAgent"]

    HEALTH & RCA & IMPACT & RECOVERY & SQL & CATALOG & GOV --> RAG["🧠 Hybrid RAG\n206 embeddings · 7 sources · pgvector"]
    RAG --> LLM["⚡ Qwen3.5 9B via Ollama"]
    LLM --> ANSWER["📝 Answer"]
```

### Hybrid RAG — 206 Embeddings Across 7 Sources

| Source | Count | Content |
|---|---|---|
| `documentation` | 137 | Platform docs, workflow guides, architecture |
| `metadata` | 28 | Recent pipeline runs and statistics |
| `schema` | 8 | Table schemas and field descriptions |
| `business` | 21 | Question-SQL example pairs |
| `runbooks` | 4 | Healing strategy operational guides |
| `recovery` | 4 | Historical recovery strategy records |
| `incident` | 2 | Recent incident root causes and evidence |

### SQL Safety Guardrails

- Only **aggregate-only mart tables** exposed to the SQL copilot — individual patient records inaccessible by design
- **13 injection guard patterns**: markdown headers (`#{2,3}\s`), role overrides (`system:`), SQL destructives (`DROP TABLE`, `DELETE FROM`), special tokens (`<|im_start|>`), and more
- **Self-correction loop**: failed SQL + error returned to LLM for one automatic fix attempt
- **500-character input limit** to prevent token-exhaustion DoS

---

## 12. Chaos Engineering

### 5 Failure Scenarios

| Scenario | Injection | Platform Response |
|---|---|---|
| `schema_drift` | Renames `GENDER` → `SEX` in CSV | SCHEMA_REPAIR strategy, column normalized |
| `null_explosion` | 30% of BIRTHDATE values nulled | REPROCESS_QUARANTINED + fill defaults |
| `duplicate_explosion` | 20% of patient rows duplicated | Deduplication strategy, EMA updated |
| `broken_lineage` | Deletes patients referenced by conditions | Orphan quarantine, lineage graph updated |
| `pipeline_failure` | Writes corrupt JSON to reports directory | Report retry from DB state |

### TTD/TTR Measurement

```python
from chaos.runner import run_scenario

result = run_scenario(
    scenario_name="null_explosion",
    batch_id="chaos_test_001",
    trigger_dag=True,
)
# {"scenario": "null_explosion", "outcome": "RECOVERED",
#  "ttd_seconds": 53, "ttr_seconds": 2}
```

Results persisted in `pipeline.chaos_results` with full timestamp audit.

### Pre-Built Demo Batch — `batch_corrupt`

```bash
python scripts/gen_batch_corrupt.py
```

Contains 128 corruptions across 24 scenario types:

| Type | Count | Expected Outcome |
|---|---|---|
| Missing values (FIRST, LAST, GENDER, med name) | 40 | Auto-heal |
| Invalid values (future dates, bad ICD, negative costs) | 35 | Mixed |
| Referential integrity violations | 16 | Quarantine |
| Observation outliers (HR, BP, temp, weight) | 16 | Quarantine |
| Duplicate records | 8 | Auto-heal |
| Temporal errors | 7 | Quarantine |
| Schema corruptions (DD/MM/YYYY format) | 6 | Auto-heal |

---

## 13. Validation Results

### Acceptance Test Results (2026-06-19) — Real Measurements

| KPI | Target | Measured | Source |
|---|---|---|---|
| DQ Score (batch_002_dirty) | ≥ 95% | **99.99%** (405,559 / 405,590) | `pipeline.runs` |
| DQ Score (batch_001 clean) | 100% | **100%** (405,563 / 405,579) | `pipeline.runs` |
| Referential Integrity | 0 orphans | **0** | `pipeline.quality` |
| Duplicate Records | 0 | **0** | `pipeline.spark_quality` |
| Health Score | ≥ 90 | **100.0 HEALTHY** | `pipeline.pipeline_health` |
| Self-Healing TTD | < 120s | **~53s** (DAG trigger → incident created) | `pipeline.incidents.created_at` |
| Self-Healing TTR | < 300s | **< 2s** in-process (incident → resolved) | `pipeline.incidents.resolved_at` |
| AI SQL Accuracy (patient count) | Correct | **1,172 ✓** | `marts.patient_demographic_summary` |
| RAG Retrieval Similarity | ≥ 0.60 | **0.737** (top result) | `pipeline.embeddings` |
| Injection Block Rate | 100% | **9/9 patterns blocked** | `spark/ai/retry_utils.py` |
| Iceberg Tables | 13 | **13** (B×5, S×5, G×3) | Amoro AMS |
| Nessie Branches | 4 | **main/dev/qa/prod persisted** | Nessie API |
| Amoro Catalog | All tables | **13 tables in nessie_lake** | Amoro AMS UI |
| Approval Flow | End-to-end | **CRITICAL → approve → unblock ✓** | `pipeline.ai_suggestions` |
| Knowledge Graph Nodes | > 0 | **190 job nodes, 29 edges** | `pipeline.graph_nodes` |
| Catalog Datasets | 5 | **5 datasets, 48 columns, 9 terms** | `catalog.*` |
| RAG Embeddings | > 100 | **206 across 7 sources** | `pipeline.embeddings` |
| Paid Dependencies | 0 | **0** | — |

### EMA Strategy Learning — Observed Progression

The `NESSIE_ROLLBACK` strategy (seeded at `success_rate=0.75`) was exercised 3 times:

| Run | Batch | Outcome | success_rate after |
|---|---|---|---|
| Seed | — | — | 0.750 |
| Run 1 | `batch_002_dirty` | SUCCESS | **0.825** |
| Run 2 | `batch_002_dirty` | SUCCESS | **0.878** |
| Run 3 | `batch_corrupt` | FAILED | **0.614** |

The EMA formula `new = 0.3 × outcome + 0.7 × old` correctly down-weighted the strategy after a failure, demonstrating live learning. Current value verified in `pipeline.recovery_strategies`.

### batch_corrupt Run — Real Pipeline Output

| Table | Total Records | Clean | Quarantined | Quarantine % |
|---|---|---|---|---|
| patients | 1,175 | 1,159 | 16 | 1.4% |
| encounters | 3,510 | 3,412 | 98 | 2.8% |
| conditions | 554 | 541 | 13 | 2.4% |
| medications | 2,005 | 76 | 1,929 | 96.2% |
| observations | 8,016 | 7,903 | 113 | 1.4% |
| **Total** | **15,260** | **13,091** | **2,169** | **14.2%** |

> **Note:** The medications table shows 96.2% quarantine because `batch_corrupt` intentionally injects extreme corruption across medications (missing names, negative costs, ghost patient references). The pipeline correctly classified the batch as **CRITICAL** and quarantined rather than silently passing bad records.

---

## 14. Roadmap

### Platform Completion

| Layer | Phases | Deliverable | Status |
|---|---|---|---|
| **Infrastructure** | 0, 1, 1.5, 2 | Airflow 3 + PostgreSQL 16 + Warehouse + Metadata | ✅ |
| **Data Processing** | 3.1–3.5, 4, 4.5 | Spark ETL + Marts + DQ + Monitoring + Iceberg Lakehouse | ✅ |
| **Catalog & Lineage** | 5, 5.5, 6, 12 | Nessie + Marquez + Amoro + Enterprise Metadata | ✅ |
| **AI & Agents** | 7, 8, 9, 10, 11 | Copilot + Self-Healing + Multi-Agent + RAG + Knowledge Graph | ✅ |
| **Governance & Ops** | 13, 14, 15 | Streamlit UI + Risk Scoring + Chaos Engineering | ✅ |

All 16 phases complete.

## 15. UI Preview

### Dashboard — Health Score · Recent Incidents · Pipeline Run History

![Dashboard](docs/screenshots/dashboard.png)

*Health Score 100.0 HEALTHY on a clean batch. Recent Incidents panel shows all 3 incidents across batches (2 SUCCESS, 1 FAILED). Pipeline Runs table shows 9 historical runs with quarantine rate per batch.*

---

### AI Copilot — Platform Q&A + Text-to-SQL

![AI Copilot](docs/screenshots/AICopilot1.png)

*Mode 1 (Platform Q&A): explains the platform's self-healing behavior in context of the latest `batch_corrupt` run. Mode 2 (Text-to-SQL): returns the top 5 conditions ranked by patient count — all queried from aggregate marts, no individual patient data exposed.*

---

### AI Copilot — Multi-Agent RCA (Diagnostic Mode)

![AI Copilot RCA](docs/screenshots/AICopilot2.png)

*PlannerAgent orchestrates RCAAgent + ImpactAgent to identify Orphan Records as root cause — 1,958 medication records and 76 demographics records with missing FK links. Output includes a structured Suggested Validation Rule and step-by-step Suggested Repair Logic.*

---

### Incident Center — Full Incident Lifecycle Tracking

![Incident Center](docs/screenshots/IncidentCenter.png)

*3 total incidents: 2 VERIFIED SUCCESS (batch_002_dirty) and 1 FAILED (batch_corrupt). Each row shows batch_id, table, error_type, severity, outcome, verification_result, confidence_score, and strategy applied (NESSIE_ROLLBACK for all orphan_record incidents).*

---

### Recovery Center — Strategy Library with Live EMA Learning

![Recovery Center](docs/screenshots/RecoveryCenter.png)

*Strategy Library sorted by `success_rate` with a live bar chart. NESSIE_ROLLBACK shows 0.6142 — down from 0.878 after 1 FAILED run on batch_corrupt. The EMA learning is directly observable in the chart without querying the database.*

---

### Approval Center — Human-in-the-Loop for CRITICAL Actions

![Approval Center](docs/screenshots/ApprovalCenter.png)

*1 action pending: `rollback_nessie_branch` on batch_002_dirty. The full action JSON is visible before the operator decides. The Airflow `wait_for_approval` sensor holds the DAG until Approve or Reject is clicked.*
---

## 16. Lessons Learned

### Lazy Imports Solve the PySpark Boundary Problem

All agent imports, PySpark imports, and RAG components load inside method bodies. The Streamlit UI (no PySpark installed) imports `spark.*` modules cleanly. Rule: if a module is expensive and not always needed, lazy-load it.

### Connection Pools Per Role Are Not Optional in Multi-Tenant Pipelines

`ReadonlyConnection` and `WriteConnection` enforce least privilege at the psycopg2 level. The AI Copilot has no code path to accidentally write through its connection — the database enforces it, not application logic.

### Keyword Routing Beats Pure Embedding for Table Selection

Patient count queries route to `patient_demographic_summary` via keyword matching. `condition_summary` has similar embedding proximity but double-counts patients with multiple conditions. Deterministic routing prevents this class of silent wrong-answer bug that embedding similarity alone misses.

### EMA Is a Lightweight Self-Improvement Loop That Actually Works

`new = 0.3 × outcome + 0.7 × old` is statistically stable after ~10 runs and computationally trivial. No ML infrastructure needed. The `NESSIE_ROLLBACK` strategy went 0.75 → 0.825 → 0.878 → 0.614 across 3 live runs — real learning observable in `pipeline.recovery_strategies`.

### Cosine Similarity Thresholds Are Domain-Specific

nomic-embed-text scores healthcare domain queries at 0.60–0.66. The documentation default of 0.70 returned zero results on every query. Tune against real domain queries, not benchmarks.

### Name Your Docker Volumes

MinIO lost all Iceberg data on every container restart because it used an anonymous volume. Naming the volume `minio-data` fixed it in one line. Most impactful single change for operational stability.

### Internal Port ≠ Host Port in Docker Networks

Marquez was unreachable from inside Docker because the code used port 5050 (host mapping) instead of 5000 (internal container port). Document every service with both ports. This bug cost several hours.

### Nessie Must Persist via JDBC

The default `IN_MEMORY` store loses all branches and Iceberg registrations on restart. Two environment variables (`NESSIE_VERSION_STORE_TYPE=JDBC`) backed by the existing PostgreSQL made the entire catalog persistent with zero data migration.

---

## 17. Known Limitations

| Limitation | Impact | Notes |
|---|---|---|
| Tested on synthetic Synthea dataset (~400K max records) | Real-world scale (10M+ records) untested | Iceberg + Spark architecture supports it; Celery workers would need horizontal scaling |
| Ollama runs on Mac host, not in Docker | Linux/Windows users need additional config | `OLLAMA_HOST=host.docker.internal` works on Docker Desktop; native Linux may differ |
| Chaos TTD/TTR measured within Airflow task execution | Does not include DAG scheduler latency (~10–30s) | Wall-clock TTD ≈ task TTD + scheduler overhead |
| EMA cold-starts at seeded defaults | First 3–5 runs on new error types use seed values | Pre-seeding from historical data would improve accuracy |
| `batch_corrupt` medications: 96.2% quarantine rate | Very high quarantine is correct behavior but triggers CRITICAL status | Demonstrates platform correctly refusing to pass critically corrupted batches |
| Single-machine Docker deployment | Not production-grade HA | Demonstrates production-grade *patterns*: governance, audit, rollback, learning |
| No unit test suite in README | Testing approach not documented | DQ rules are individually testable; healing strategies have verification engine |

---

## 18. Contributing

Contributions are welcome. The highest-value areas are:

| Area | What Would Help |
|---|---|
| **Screenshots** | Real Streamlit screenshots replacing the ASCII art in Section 15 |
| **Linux testing** | Verify `setup.sh` on Ubuntu/Debian; fix any `host.docker.internal` issues |
| **DQ rules** | Add rules for additional Synthea tables (allergies, procedures, imaging) |
| **Healing strategies** | Add new strategies to `spark/healing/strategy_library.py` |
| **RAG sources** | Expand `docs/` with additional platform documentation |
| **CI/CD** | GitHub Actions workflow running DQ rule unit tests |


<div align="center">

**Zero paid dependencies. 100% open-source.**

Apache Airflow · Apache Spark · Apache Iceberg · Apache Nessie · Apache Amoro  
PostgreSQL · pgvector · MinIO · Ollama · Streamlit · Marquez · NetworkX

</div>
