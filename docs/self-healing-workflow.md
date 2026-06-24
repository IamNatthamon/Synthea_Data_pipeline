# Self-Healing Workflow

## Overview

When the main DAG (`self_healing_synthea_basic`) processes a batch, it runs a 5-stage lifecycle:

```
Load → Validate → Heal → Promote → Monitor
```

## Stage 1: Load

**Task:** `load_tables`

Reads CSV files from `include/data/synthea/input/<batch_id>/` and loads them into:
- `synthea.patients`
- `synthea.conditions`
- `synthea.encounters`
- `synthea.medications`
- `synthea.observations`

Each record is tagged with `batch_id` for full traceability.

## Stage 2: Validate (Data Quality)

**Tasks:** `run_dq_patients`, `run_dq_conditions`, `run_dq_encounters`, `run_dq_medications`, `run_dq_observations`

DQ rules per table (in `spark/dq/`):

| Table | Rules Checked |
|---|---|
| patients | Required fields (Id, BIRTHDATE, FIRST, LAST, GENDER), valid dates, no future birthdates |
| conditions | Valid ICD codes, referential integrity (patient + encounter must exist), temporal ordering |
| encounters | Valid dates, referential integrity (patient must exist), no future encounter dates |
| medications | Non-null description, positive cost, referential integrity |
| observations | Vital sign range validation (HR, BP, temp, weight, BMI) |

Failed records are written to:
- `pipeline.quarantine` (DB)
- `include/data/synthea/quarantine/<batch_id>/<table>_bad_records.csv` (file)

## Stage 3: Self-Healing

**Tasks:** `run_healing`, `wait_for_approval` (CRITICAL actions only)

### Root Cause Analysis (`spark/healing/root_cause_engine.py`)
Maps DQ failure patterns to known error types:
- `MISSING_VALUE` — required field is null/empty
- `INVALID_VALUE` — value is out of range or wrong format
- `DUPLICATE_RECORD` — exact or near-duplicate rows
- `REFERENTIAL_INTEGRITY` — foreign key violation
- `SCHEMA_DRIFT` — unexpected column names
- `TEMPORAL_ERROR` — date ordering violation
- `OUTLIER` — statistical outlier in vital signs

### Strategy Selection (`spark/healing/strategy_library.py`)
Each error type maps to a healing strategy with risk level:

| Error Type | Strategy | Risk |
|---|---|---|
| MISSING_VALUE | fill_defaults | LOW |
| DUPLICATE_RECORD | deduplicate | LOW |
| INVALID_VALUE | normalize_values | MEDIUM |
| SCHEMA_DRIFT | rename_columns | MEDIUM |
| TEMPORAL_ERROR | flag_and_quarantine | HIGH |
| REFERENTIAL_INTEGRITY | quarantine_orphans | HIGH |
| OUTLIER (extreme) | quarantine | CRITICAL |

### Governance Gate (`spark/governance/risk_scorer.py`)
Before any healing action executes:
- **LOW / MEDIUM** — auto-execute
- **HIGH** — log to `pipeline.ai_suggestions`, send email notification
- **CRITICAL** — `wait_for_approval` sensor blocks pipeline until a human approves via the Streamlit Approvals page (`08_approvals.py`)

## Stage 4: Promote to Marts

**Tasks:** `build_mart_*`

After healing, mart tables are rebuilt from the clean `synthea.*` data:
- `marts.patient_demographic_summary` — patient counts by age group + gender
- `marts.condition_summary` — condition prevalence across all patients
- `marts.condition_age_summary` — condition × age group breakdown
- `marts.cost_by_condition_age` — cost analytics by condition + age

## Stage 5: Monitor

**Tasks:** `run_monitoring`

Computes and writes:
- `pipeline.table_statistics` — row counts, null counts per table
- `pipeline.data_drift` — DQ failure delta vs previous run (STABLE / WARNING / CRITICAL)
- `pipeline.pipeline_health` — composite score: DQ score × 0.6 + Drift score × 0.4

Health score interpretation:
- `≥ 90` → HEALTHY (green)
- `70–89` → WARNING (yellow)
- `< 70` → CRITICAL (red)

## Incident Lifecycle

Every healing event creates a record in `pipeline.incidents`:

```
created → [healing attempt] → RECOVERED | PARTIAL | FAILED
```

The multi-agent system (8 agents in `spark/agents/`) can be invoked via the AI Copilot to investigate any incident in natural language.

## Approval Flow (CRITICAL Actions)

1. Risk scorer flags action as CRITICAL
2. Healing engine writes pending row to `pipeline.ai_suggestions`
3. DAG reaches `wait_for_approval` sensor — pauses (timeout: 1 hour)
4. Email notification sent via Airflow → Mailpit
5. User opens Streamlit → Approvals page → clicks Approve or Reject
6. Sensor detects approval → pipeline resumes
7. If rejected → healing step is skipped → records quarantined instead
