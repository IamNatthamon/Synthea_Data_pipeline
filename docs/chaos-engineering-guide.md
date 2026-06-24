# Chaos Engineering Guide

## Overview

The chaos engineering module (`chaos/`) simulates realistic data pipeline failures to demonstrate the platform's self-healing capability. Five scenarios are supported, covering the most common failure modes in healthcare ETL pipelines.

## Demo Batch

Use `batch_corrupt` for all chaos demos — it was purpose-built with 128 pre-injected corruption records across 24 scenario types.

```bash
# Trigger via Airflow REST API
curl -X POST http://localhost:8080/api/v2/dags/self_healing_synthea_basic/dagRuns \
  -H "Content-Type: application/json" -u admin:admin \
  -d '{"conf":{"batch_id":"batch_corrupt"}}'
```

Expected demo outcome for `batch_corrupt`:
- **Detected issues:** ~100
- **Auto-healed:** ~75
- **Quarantined:** ~25
- **Pipeline status:** SUCCESS WITH WARNINGS
- **Health score:** 88–94

## Five Chaos Scenarios

### 1. Schema Drift

**Simulates:** Hospital system upgrade renames a column (e.g., `GENDER` → `SEX`).

**Injection:**
```python
from chaos.simulators import inject_schema_drift
inject_schema_drift("chaos_test_001")
# Renames GENDER column to SEX in patients.csv
```

**How the platform heals:** DQ rule detects unexpected column name → SCHEMA_DRIFT incident → strategy `rename_columns` maps SEX back to GENDER → record repaired.

**Metrics:** TTD (time to detect) typically < 30s (within DQ task execution).

---

### 2. Null Explosion

**Simulates:** ETL transformation bug nulls out a required field (e.g., BIRTHDATE) for 30% of records.

**Injection:**
```python
from chaos.simulators import inject_null_explosion
inject_null_explosion("chaos_test_001", column="BIRTHDATE", pct=0.30)
```

**How the platform heals:**
- Records with null BIRTHDATE → MISSING_VALUE incident
- Strategy: `fill_defaults` for non-critical fields, `quarantine` for BIRTHDATE (required for age calculations)
- ~30% of injected records auto-healed, remainder quarantined

---

### 3. Duplicate Explosion

**Simulates:** Accidental double-load or ETL retry without deduplication.

**Injection:**
```python
from chaos.simulators import inject_duplicate_explosion
inject_duplicate_explosion("chaos_test_001", pct=0.20)
# Duplicates 20% of patient rows
```

**How the platform heals:** DQ rule detects duplicate `Id` values → DUPLICATE_RECORD incident → strategy `deduplicate` keeps first occurrence → healed records restored to clean set.

---

### 4. Broken Lineage

**Simulates:** Partial load failure where condition/medication records arrive but the corresponding patient records do not (referential integrity break).

**Injection (requires a batch already in the DB):**
```python
from chaos.simulators import inject_broken_lineage
# Requires a PostgresHook or compatible DB connection
inject_broken_lineage(hook, chaos_batch_id="batch_002_dirty")
# Deletes 10 patients that have conditions referencing them
```

**How the platform heals:** DQ rule detects orphan conditions → REFERENTIAL_INTEGRITY incident → strategy `quarantine_orphans` isolates the orphan records → pipeline continues with clean data.

**Note:** The deleted patients are gone from the DB — this cannot be auto-healed. All orphan records are quarantined.

---

### 5. Pipeline Failure

**Simulates:** A failed pipeline write producing a corrupted batch summary file (e.g., partial JSON write during a crash).

**Injection:**
```python
from chaos.simulators import inject_pipeline_failure
inject_pipeline_failure("chaos_test_001")
# Writes {invalid json: ,,} to reports/batch_summary_chaos_test_001.json
```

**How the platform heals:** Report parser detects malformed JSON → incident logged → pipeline retries the report generation step from the DB state → valid report produced.

---

## Running a Full Chaos Test via the Runner

The `chaos/runner.py` orchestrates end-to-end chaos testing with TTD/TTR measurement:

```python
from chaos.runner import run_scenario

# Runs injection → DAG trigger → polls for detection → polls for recovery
result = run_scenario(
    scenario_name="schema_drift",
    batch_id="chaos_test_001",
    trigger_dag=True,
)
# Returns: {run_id, scenario, outcome, ttd_seconds, ttr_seconds}
```

Results are written to `pipeline.chaos_results` with full TTD/TTR metrics.

## Chaos Results Table

```sql
SELECT scenario, batch_id, ttd_seconds, ttr_seconds, outcome, injected_at
FROM pipeline.chaos_results
ORDER BY injected_at DESC;
```

| Column | Description |
|---|---|
| `ttd_seconds` | Time to Detect — seconds from injection to first incident record |
| `ttr_seconds` | Time to Recover — seconds from detection to resolved outcome |
| `outcome` | RECOVERED / PARTIAL / FAILED / PENDING |

## Resetting Chaos Test Data

After chaos testing, `chaos_test_001` CSV files will be mutated (GENDER renamed, rows nulled, etc.). Reset before the next demo:

```bash
# Copy clean data from batch_001 to reset chaos_test_001
cp include/data/synthea/input/batch_001/*.csv \
   include/data/synthea/input/chaos_test_001/
```

## batch_corrupt Corruption Inventory

The `batch_corrupt` batch was generated by `scripts/gen_batch_corrupt.py` and contains 128 pre-injected corruption records across 24 scenario types:

| Scenario | Table | Records | Expected Outcome |
|---|---|---|---|
| Missing FIRST/LAST/GENDER | patients | 30 | Auto-heal |
| Non-standard GENDER values | patients | 8 | Auto-heal (normalize) |
| BIRTHDATE wrong format (DD/MM/YYYY) | patients | 6 | Auto-heal (reparse) |
| Future BIRTHDATE (2027–2030) | patients | 5 | Quarantine |
| BIRTHDATE before 1900 | patients | 3 | Quarantine |
| Duplicate patients | patients | 4 | Auto-heal (dedup) |
| Negative HEALTHCARE_EXPENSES | patients | 4 | Auto-heal (abs) |
| Duplicate encounters | encounters | 4 | Auto-heal (dedup) |
| Ghost patient references | encounters | 6 | Quarantine |
| Future encounter dates | encounters | 4 | Quarantine |
| Invalid ICD codes | conditions | 5 | Quarantine |
| Ghost encounter references | conditions | 5 | Quarantine |
| Condition before BIRTHDATE | conditions | 3 | Quarantine |
| Missing medication description | medications | 10 | Auto-heal |
| Negative TOTALCOST | medications | 6 | Auto-heal (abs) |
| Ghost patient references | medications | 5 | Quarantine |
| Invalid medication names | medications | 4 | Auto-heal |
| Heart rate > 300 bpm | observations | 3 | Quarantine |
| Body temperature < 25°C or > 45°C | observations | 3 | Quarantine |
| Systolic BP > 300 mmHg | observations | 3 | Quarantine |
| Body weight < 1 kg or > 500 kg | observations | 3 | Quarantine |
| Borderline HR 250–299 bpm | observations | 4 | Auto-heal (cap) |
