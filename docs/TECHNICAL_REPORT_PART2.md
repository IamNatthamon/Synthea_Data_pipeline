# TECHNICAL REPORT — ส่วนที่ 2
# บทที่ 7–14: Airflow, DQ Engine, Self-Healing Core

---

# บทที่ 7: Airflow Orchestration Layer

## 7.1 DAG Design

Platform มี 2 DAGs หลัก:

### DAG 1: self_healing_synthea_basic (01_self_healing.py)

**Purpose:** Main pipeline DAG ที่ทำทุกอย่างตั้งแต่ CSV ingestion จนถึง warehouse loading และ self-healing

**Schedule:** `schedule=None` — triggered manually หรือ via API

**Tags:** `["synthea", "self-healing", "phase-1"]`

**on_failure_callback:** `_send_failure_notification` — ส่ง email notification ผ่าน Mailpit เมื่อ task ใดก็ตามล้มเหลว

### DAG 2: lineage_builder (02_lineage_builder.py)

**Purpose:** Refresh knowledge graph จาก Marquez lineage data

**Schedule:** ทุก 30 นาที (`schedule="*/30 * * * *"`)

**Logic:** fetch jobs/datasets จาก Marquez REST API → build NetworkX graph → persist ใน `pipeline.graph_nodes` + `pipeline.graph_edges`

## 7.2 Task Graph (self_healing_synthea_basic)

```
prepare_batch
    ↓
load_tables
    ↓
validate_schema
    ↓
diagnose_and_heal_tables
    ↓
check_relationships
    ↓
write_quality_reports
    ↓
write_batch_health_summary ──→ final_output_check ──→ test_db_conn
    ↓
write_metadata_to_postgres
    ↓
run_self_healing
    ↓
wait_for_approval (sensor)
    ↓
test_patients_loader ──→ load_conditions ──→ load_encounters ──→ load_medications ──→ load_observations
    ↓
send_email_notification
```

**Total Tasks:** 15 tasks ใน dependency chain

## 7.3 Task Responsibilities

### prepare_batch
- อ่าน `dag_run.conf["batch_id"]` หรือใช้ default `batch_001`
- สร้าง directory structure: `input/`, `repaired/`, `quarantine/`, `reports/`
- Return batch dict ที่ XCom pass ไป downstream tasks

### load_tables
- อ่าน CSV metadata (row count, column count, column names) สำหรับทั้ง 5 tables
- ไม่ load data ทั้งหมดเข้า memory — อ่านแค่ metadata เพื่อ efficiency

### validate_schema
- ตรวจสอบว่าทุก required column มีอยู่ใน CSV
- Required columns ถูก define ใน `Config.REQUIRED_COLUMNS`:
  - patients: `["Id", "BIRTHDATE", "GENDER"]`
  - encounters: `["Id", "START", "PATIENT", "ENCOUNTERCLASS"]`
  - conditions: `["START", "PATIENT", "ENCOUNTER", "CODE", "DESCRIPTION"]`
  - observations: `["DATE", "PATIENT", "CODE", "DESCRIPTION"]`
  - medications: `["START", "PATIENT", "ENCOUNTER", "CODE", "DESCRIPTION"]`
- Raise `ValueError` ถ้า schema validation fail → DAG failed immediately (ไม่ continue)

### diagnose_and_heal_tables
- อ่าน CSV แต่ละ table ด้วย `pd.read_csv(dtype=str, keep_default_na=False)`
- `dtype=str` บังคับทุก column เป็น string — ป้องกัน pandas type inference errors
- `keep_default_na=False` ป้องกัน pandas แปลง "NA", "None", "" เป็น NaN โดยอัตโนมัติ
- ทุก record ผ่าน `_heal_record()` ที่ทำ:
  1. `_normalize_record()` — strip whitespace, normalize None/nan/null variants, uppercase GENDER
  2. Check required fields
  3. Parse date fields
  4. Check GENDER ∈ {"M", "F"}
- Records ที่ผ่านถูก write ไป `repaired/` directory
- Records ที่ fail ถูก write ไป `quarantine/` directory พร้อม error details

### check_relationships
- โหลด repaired CSVs สำหรับทุก table
- ตรวจ FK relationships ตาม `Config.RELATIONSHIPS`:
  - encounters.PATIENT → patients.Id
  - conditions.PATIENT → patients.Id
  - conditions.ENCOUNTER → encounters.Id
  - medications.PATIENT → patients.Id
  - medications.ENCOUNTER → encounters.Id
  - observations.PATIENT → patients.Id
  - observations.ENCOUNTER → encounters.Id
- Orphan records ถูกเพิ่มเข้า quarantine CSV

### write_metadata_to_postgres
- Insert ไป `pipeline.runs` (1 row per batch)
- Insert ไป `pipeline.quality` (1 row per table per batch)
- Insert ไป `pipeline.quarantine` (1 row per quarantined record)
- ใช้ DELETE + INSERT pattern (idempotent) ในกรณีที่ dag_run_id ซ้ำ

### run_self_healing
- เรียก `trigger_self_healing(batch_id, dag_run_id, hook)` จาก `spark/healing/orchestrator.py`
- Execution timeout: 5 นาที
- Return healing summary dict ผ่าน XCom

### wait_for_approval (Sensor)
- `@task.sensor(poke_interval=60, timeout=3600, execution_timeout=None)`
- Short-circuit ถ้า `pending_approvals == 0` (return True immediately)
- Poll `pipeline.ai_suggestions` ทุก 60 วินาที
- Return True เมื่อไม่มี pending actions ใน 2 ชั่วโมงที่ผ่านมา

## 7.4 Config Class Design

```python
class Config:
    BASE_DIR = Path(os.getenv("AIRFLOW_HOME", "/opt/airflow"))
    DATA_DIR = BASE_DIR / "include" / "data" / "synthea"
    POSTGRES_CONN_ID = os.getenv("PIPELINE_POSTGRES_CONN_ID", "postgres_pipeline")
    
    TABLES = {
        "patients": "patients.csv",
        "encounters": "encounters.csv",
        ...
    }
    
    RELATIONSHIPS = {
        "encounters": [("PATIENT", "patients", "Id")],
        "conditions": [("PATIENT", "patients", "Id"), ("ENCOUNTER", "encounters", "Id")],
        ...
    }
```

Config class เป็น static configuration สำหรับ DAG ทำให้ config อยู่ใน single place และ testable

## 7.5 Email Notification System

Platform ใช้ Mailpit เป็น local SMTP server:
- **SMTP Host:** `mailpit:1025` (internal)
- **UI:** `http://localhost:8025`
- **Trigger:** ทุก batch run ส่ง notification พร้อม quarantine/healing summary
- **Failure notification:** `on_failure_callback=_send_failure_notification` ส่ง email เมื่อ task ล้มเหลว

สำหรับ production deployment แค่เปลี่ยน SMTP connection ใน Airflow ไป Gmail/AWS SES โดยไม่ต้องแก้ DAG code

---

# บทที่ 8: Data Quality Engine

## 8.1 DQ Framework

Platform มี 2 layers ของ data quality:

**Layer 1: DAG-Level DQ** (ใน Airflow DAG tasks)
- Field validation (required fields, date parsing, gender values)
- Referential integrity checking
- ทำงานบน CSV ก่อน load เข้า PostgreSQL
- Result: quarantine CSV + quality metrics

**Layer 2: Spark DQ** (spark/dq/)
- ทำงานบน data ใน PostgreSQL หลัง load
- 26 rules across 5 tables
- Result: `pipeline.spark_quality` table

## 8.2 DAG-Level DQ Rules

### 8.2.1 Required Field Validation

```python
for column in Config.REQUIRED_COLUMNS[table_name]:
    if _is_blank(cleaned.get(column)):
        return {"status": "quarantined", "error_type": "missing_required_field"}
```

`_is_blank()` function handle หลาย blank patterns:
```python
def _is_blank(value) -> bool:
    if pd.isna(value): return True
    text = str(value).strip()
    return text == "" or text.lower() in {"nan", "none", "null"}
```

### 8.2.2 Date Validation

```python
for column in Config.DATE_COLUMNS.get(table_name, []):
    parsed = pd.to_datetime(value, errors="coerce")
    if pd.isna(parsed):
        return {"status": "quarantined", "error_type": "invalid_date"}
    cleaned[column] = parsed.strftime("%Y-%m-%d")  # normalize to ISO format
```

Date validation ทำสองอย่างพร้อมกัน: ตรวจสอบ validity และ normalize format เป็น `YYYY-MM-DD`

### 8.2.3 Gender Validation

```python
if table_name == "patients":
    gender = cleaned.get("GENDER")
    if gender not in {"M", "F"}:
        return {"status": "quarantined", "error_type": "invalid_gender"}
```

Gender validation strict: ยอมรับเฉพาะ `M` หรือ `F` เท่านั้น (uppercase normalized ก่อนหน้านี้แล้ว)

### 8.2.4 Referential Integrity

```python
for fk_column, ref_table, ref_column in relationship_rules:
    valid_refs = _get_reference_values(repaired_tables, ref_table, ref_column)
    for idx, row in df.iterrows():
        if str(fk_value) not in valid_refs:
            orphan_indexes.add(idx)
```

Relationship check ใช้ set lookup (`str(fk_value) not in valid_refs`) เพื่อ O(1) per record แทน O(n) DataFrame filter

## 8.3 Table Health Decision Logic

```python
def _decide_table_health(metrics: dict) -> str:
    quarantine_rate = quarantined / total
    healing_rate = healed / total
    
    if total == 0: return "CRITICAL"
    if quarantine_rate > 0.10: return "CRITICAL"      # > 10% quarantined
    if quarantine_rate > 0 or healing_rate > 0.50:    # any quarantine or > 50% healed
        return "WARNING"
    return "HEALTHY"
```

**Batch Health:** CRITICAL ถ้ามี table ใด CRITICAL, WARNING ถ้ามี WARNING, HEALTHY ถ้าทุก table HEALTHY

## 8.4 Spark DQ Rules (26 Rules)

Spark DQ layer ทำงานบน data ใน PostgreSQL หลังจาก load เสร็จ ครอบคลุม 26 rules ที่ดักจับ data quality issues ที่ซับซ้อนกว่า field-level validation:

**ประเภทของ Spark DQ Rules:**
1. **Completeness Rules** — null rate ต่ำกว่า threshold ที่กำหนด
2. **Uniqueness Rules** — ไม่มี duplicate records (primary key uniqueness)
3. **Validity Rules** — values อยู่ใน expected range (เช่น heart rate 40-200 bpm)
4. **Consistency Rules** — cross-table consistency (encounter date ≥ patient birthdate)
5. **Timeliness Rules** — date values ไม่ใช่อนาคต (future date check)
6. **Volume Rules** — row count อยู่ใน expected range (± 3σ)

## 8.5 Quarantine Record Structure

ทุก quarantined record มี fields ต่อไปนี้:

```
batch_id         — batch ที่ record นี้มาจาก
dag_run_id       — Airflow run ID
table_name       — ชื่อ table
record_key       — unique identifier ของ record
error_type       — missing_required_field | invalid_date | invalid_gender | orphan_record
issue_detail     — human-readable description ของ error
severity         — high
action_taken     — moved_to_quarantine
raw_record_json  — JSON ของ record ต้นฉบับ
source_file      — path ของ CSV ต้นฉบับ
```

---

# บทที่ 9: Self-Healing Engine

## 9.1 Healing Philosophy

Self-Healing Engine ถูกออกแบบตาม 3 principles:

1. **Deterministic over Probabilistic** — ใช้ rule-based RCA ไม่ใช่ LLM เพื่อให้ reproducible และ auditable
2. **Conservative over Aggressive** — fail safe: ถ้าหา strategy ไม่ได้ → log และ stop (ไม่ guess)
3. **Learn over Static** — ทุก outcome อัปเดต EMA ทำให้ system ดีขึ้นเรื่อยๆ

## 9.2 9-Step Healing Lifecycle

### Step 1: Detection (Short-Circuit)

```python
def _has_quarantine_records(batch_id, hook) -> bool:
    rows = hook.get_records(
        "SELECT COUNT(*) FROM pipeline.quarantine WHERE batch_id = %s",
        parameters=(batch_id,),
    )
    return (rows[0][0] if rows else 0) > 0
```

ถ้าไม่มี quarantine records → return `{"status": "skipped", "reason": "no_quarantine_records"}` ทันที ไม่ต้องทำขั้นตอนที่เหลือ

### Step 2: Seed Strategy Library (Idempotent)

```python
from spark.healing.strategy_library import seed_strategies
seeded = seed_strategies(hook)
```

`seed_strategies()` insert 4 default strategies เข้า `pipeline.recovery_strategies` โดยใช้ `ON CONFLICT DO NOTHING` pattern — idempotent ทำซ้ำกี่ครั้งก็ได้

### Step 3: Root Cause Analysis

```python
from spark.healing.root_cause_engine import analyze
rca = analyze(batch_id, dag_run_id)
# Returns: {error_type, severity, confidence_score, root_cause, evidence, primary_table}
```

RCA เป็น deterministic — ไม่ใช้ LLM ทำให้ predictable และ fast

### Step 4: Strategy Selection

```python
strategy = get_best_strategy(hook, rca["error_type"], allow_high_risk=False)
if strategy is None:
    strategy = get_best_strategy(hook, rca["error_type"], allow_high_risk=True)
```

**Two-pass selection:**
- Pass 1: หา strategy สำหรับ error_type นี้ ที่ risk_level != CRITICAL
- Pass 2: ถ้าไม่มี → ยอมรับ HIGH risk (แต่ยังไม่รับ CRITICAL)
- ถ้ายังไม่มี → return `{"status": "no_strategy"}`

**Scoring formula:** `ORDER BY (success_rate * confidence_score) DESC`

### Step 5: Create Incident Record

```python
incident_id = _insert_incident(rca, batch_id, dag_run_id, strategy["strategy_name"], hook)
```

INSERT ไป `pipeline.incidents` ด้วย `outcome='PENDING'` — incident record สร้างก่อน execute ทำให้ audit trail สมบูรณ์แม้ว่า execution จะ fail

### Step 6: Execute Action Steps with Governance Gate

```python
for step in strategy["action_steps"]:
    action = step["action"]
    action_risk = score_action(action, context={"record_count": record_count})
    gate_result = check_and_gate(action, context, action_risk)
    
    if gate_result["gated"]:
        pending_approvals += 1
        _log_action(..., status="PENDING")
        continue  # ข้ามและรอ approval
    
    step_status, message = _execute_action_step(step, rca, batch_id, hook)
    _log_action(..., status=step_status)
```

**Governance Gate Flow:**
- ทุก action ถูก score ก่อน execute
- CRITICAL actions → insert ไป `pipeline.ai_suggestions` + increment `pending_approvals`
- `wait_for_approval` sensor ใน DAG รอจนกว่าทุก CRITICAL action จะถูก approve

### Step 7: Verification

```python
from spark.healing.verification_engine import verify_recovery
verification = verify_recovery(batch_id, primary_table, pre_rate, hook)
# Returns: "VERIFIED" | "PARTIAL" | "FAILED"
```

**Verification Logic:**
```
post_rate < pre_rate * 0.5 → VERIFIED  (ลดลงมากกว่า 50%)
post_rate < pre_rate       → PARTIAL   (ลดลงบ้าง)
post_rate >= pre_rate      → FAILED    (ไม่ดีขึ้นเลย หรือแย่ลง)
```

### Step 8: Rollback on Failure

```python
if verification == "FAILED":
    from spark.healing.rollback_engine import rollback_postgres
    rollback_info = rollback_postgres(batch_id, hook)
```

PostgreSQL rollback ลบ records ทั้งหมดใน `synthea.*` สำหรับ batch นี้ แต่ **preserve** `pipeline.incidents` และ `pipeline.quarantine` เพื่อ audit trail

### Step 9: Learn from Outcome

```python
from spark.healing.learning_engine import update_strategy_success_rate, resolve_incident
update_strategy_success_rate(strategy["strategy_id"], final_outcome, hook)
resolve_incident(incident_id, final_outcome, verification, hook)
```

EMA update และ incident resolution เป็น สองสิ่งที่ทำเสมอ ไม่ว่า outcome จะเป็นอะไร

## 9.3 Action Step Executor

`_execute_action_step()` implement 8 action types:

| Action | Behavior |
|---|---|
| `fetch_quarantine_records` | COUNT quarantine records สำหรับ error_type → SUCCESS |
| `attempt_field_imputation` | SKIPPED (requires manual review — placeholder) |
| `notify_data_team` | Log notification → SUCCESS |
| `flag_records_for_manual_review` | Log flagging → SUCCESS |
| `normalize_gender_column` | Log normalization → SUCCESS |
| `get_last_good_nessie_hash` | Fetch Nessie branch HEAD hash via REST API |
| `rollback_nessie_branch` | Revert Nessie branch via PUT API (CRITICAL risk) |
| `reprocess_batch` | SKIPPED (requires manual DAG re-trigger) |

**Note:** หลาย actions เป็น "logging" actions แทนที่จะ "doing" — นี่คือ deliberate design สำหรับ safe initial implementation ที่สามารถ extend ได้ในอนาคต

## 9.4 Healing Result Schema

```python
return {
    "batch_id": batch_id,
    "dag_run_id": dag_run_id,
    "incident_id": incident_id,
    "error_type": rca["error_type"],
    "strategy_applied": strategy["strategy_name"],
    "confidence_score": rca["confidence_score"],
    "verification_result": verification,      # VERIFIED | PARTIAL | FAILED
    "outcome": final_outcome,                 # SUCCESS | PARTIAL | FAILED
    "rollback_performed": rollback_info is not None,
    "incidents_created": 1,
    "pending_approvals": pending_approvals,
    "status": "completed",
}
```

Result นี้ถูก pass ไป `wait_for_approval` sensor ผ่าน XCom เพื่อ check `pending_approvals`

---

# บทที่ 10: Root Cause Analysis Engine

## 10.1 Classification Logic

RCA Engine ทำงาน 3 ขั้นตอน:

**ขั้นตอน 1: Fetch Error Summary**
```python
error_summary = _fetch_error_summary(dag_run_id=dag_run_id)
# Query: GROUP BY table_name, error_type ORDER BY error_count DESC
```

**ขั้นตอน 2: Fetch Drift Signals**
```python
drift_signals = _fetch_drift_signals(dag_run_id)
# Query: pipeline.data_drift WHERE drift_severity != 'STABLE'
```

**ขั้นตอน 3: Fetch Volume Anomalies**
```python
volume_anomalies = _fetch_volume_anomalies(dag_run_id)
# Query: pipeline.volume_trend WHERE volume_status != 'STABLE'
```

## 10.2 Root Cause Inference

```python
def _infer_root_cause(error_summary, drift_signals, volume_anomalies) -> dict:
    top = error_summary[0]  # Most frequent error type
    error_type = top["error_type"]
    
    root_cause_map = {
        "orphan_record": "Upstream FK violation...",
        "missing_required_field": "Required fields are null/empty...",
        "invalid_date": "Date format mismatch...",
        "invalid_gender": "Gender field contains invalid values...",
    }
    
    root_cause = root_cause_map.get(error_type, f"Unknown error pattern...")
    
    # Augment with drift context
    if drift_signals:
        critical_drift = [d for d in drift_signals if d["drift_severity"] == "CRITICAL"]
        if critical_drift:
            root_cause += f" CRITICAL drift detected..."
```

## 10.3 Confidence Scoring Model

```python
confidence = 0.5                           # Base confidence
confidence += 0.1 * min(len(error_summary), 3)  # More error types = more confident
if drift_signals: confidence += 0.1        # Drift evidence adds confidence
if volume_anomalies: confidence += 0.1     # Volume anomaly adds confidence
confidence = min(confidence, 0.95)         # Cap at 95% (never 100% certain)
```

**Maximum confidence: 0.95** — system ไม่ claim 100% certainty เพื่อ intellectual honesty

## 10.4 Severity Model

```python
severity = "HIGH" if error_count > 100 else ("MEDIUM" if error_count > 10 else "LOW")
if error_type == "orphan_record":
    severity = "HIGH"  # orphan records always HIGH regardless of count
```

`orphan_record` ถูก force เป็น HIGH เพราะ FK violations มี data integrity implications ที่รุนแรงกว่า simple field errors

## 10.5 Evidence Structure

```python
evidence = {
    "top_error_types": [
        {"table": r["table_name"], "error_type": r["error_type"], "count": r["error_count"]}
        for r in error_summary[:5]
    ],
    "affected_tables": [unique list],
    "quarantine_count": sum(r["error_count"] for r in error_summary),
    "drift_signals": [...],
    "volume_anomalies": [...],
}
```

Evidence ถูก serialize เป็น JSONB ใน `pipeline.incidents.evidence` สำหรับ audit และ AI agent use

---

# บทที่ 11: Recovery Strategy Engine

## 11.1 Strategy Registry

Strategy library มี 4 default strategies ที่ seed เข้า database:

### Strategy 1: REPROCESS_QUARANTINED

```python
{
    "strategy_name": "REPROCESS_QUARANTINED",
    "error_type": "missing_required_field",
    "action_steps": [
        {"step": 1, "action": "fetch_quarantine_records", "params": {"error_type": "missing_required_field"}},
        {"step": 2, "action": "attempt_field_imputation", "params": {"source": "related_tables"}},
        {"step": 3, "action": "notify_data_team", "params": {"channel": "smtp", "reason": "manual_review_required"}},
    ],
    "success_rate": 0.65,
    "confidence_score": 0.65,
    "risk_level": "LOW",
}
```

**เหมาะกับ:** missing required field ที่อาจ impute ได้จาก related tables
**Risk:** LOW — ไม่มี data modification ที่ irreversible

### Strategy 2: QUARANTINE_EXTEND

```python
{
    "strategy_name": "QUARANTINE_EXTEND",
    "error_type": "invalid_date",
    "success_rate": 0.90,
    "risk_level": "LOW",
}
```

**เหมาะกับ:** date format issues ที่ต้องการ manual normalization
**Success rate สูง (0.90):** เพราะ date issues มักแก้ง่ายด้วย format conversion

### Strategy 3: SCHEMA_REPAIR

```python
{
    "strategy_name": "SCHEMA_REPAIR",
    "error_type": "invalid_gender",
    "action_steps": [
        {"step": 1, "action": "normalize_gender_column", "params": {"valid_values": ["M", "F"]}},
        {"step": 2, "action": "flag_records_for_manual_review"},
    ],
    "success_rate": 0.80,
    "risk_level": "LOW",
}
```

**เหมาะกับ:** schema drift ที่ต้องการ normalization
**Action step 1 risk:** `normalize_gender_column` → LOW (จาก risk_scorer)

### Strategy 4: NESSIE_ROLLBACK

```python
{
    "strategy_name": "NESSIE_ROLLBACK",
    "error_type": "orphan_record",
    "action_steps": [
        {"step": 1, "action": "get_last_good_nessie_hash"},
        {"step": 2, "action": "rollback_nessie_branch"},  # CRITICAL!
        {"step": 3, "action": "reprocess_batch"},
    ],
    "success_rate": 0.75,
    "risk_level": "HIGH",
}
```

**เหมาะกับ:** orphan records ที่ต้องการ revert lakehouse state
**Step 2 risk:** `rollback_nessie_branch` → CRITICAL (จาก risk_scorer) — จะถูก gate ไว้รอ approval เสมอ

## 11.2 Selection Algorithm

```python
def get_best_strategy(hook, error_type, allow_high_risk=False):
    risk_filter = "AND risk_level != 'CRITICAL'" if not allow_high_risk else ""
    
    rows = hook.get_records(f"""
        SELECT strategy_id, strategy_name, ...
        FROM pipeline.recovery_strategies
        WHERE error_type = %s {risk_filter}
        ORDER BY (success_rate * confidence_score) DESC
        LIMIT 1
    """, parameters=(error_type,))
```

**Scoring:** `success_rate × confidence_score` — คูณสองตัวเพราะ strategy ที่ดีต้องทั้ง effective และ reliable

**Two-pass approach:**
- Pass 1: ลอง non-CRITICAL strategies ก่อน (conservative)
- Pass 2: ถ้าไม่มี → รับ HIGH risk strategies (กรณี orphan_record)
- ไม่มี Pass 3 สำหรับ CRITICAL-level strategies — ต้องผ่าน governance gate เสมอ

## 11.3 EMA Learning Progression (Observed)

| Run | Strategy | Outcome | Old Rate | New Rate | Formula |
|---|---|---|---|---|---|
| Seed | NESSIE_ROLLBACK | — | — | 0.750 | Initial seed |
| Run 1 | NESSIE_ROLLBACK | SUCCESS (1.0) | 0.750 | 0.825 | 0.7×0.750 + 0.3×1.0 |
| Run 2 | NESSIE_ROLLBACK | SUCCESS (1.0) | 0.825 | 0.878 | 0.7×0.825 + 0.3×1.0 |
| Run 3 | NESSIE_ROLLBACK | FAILED (0.0) | 0.878 | 0.614 | 0.7×0.878 + 0.3×0.0 |

ค่า 0.614 สังเกตได้ใน `pipeline.recovery_strategies` table จริง — นี่คือ **live learning** ที่ verify ได้

---

# บทที่ 12: Governance Engine

## 12.1 Risk Scoring

Risk Scorer ใช้ static rule table ที่ map action type ไป risk level:

```python
RISK_RULES = {
    "NESSIE_ROLLBACK": "CRITICAL",
    "rollback_nessie_branch": "CRITICAL",
    "SCHEMA_REPAIR": "HIGH",
    "normalize_gender_column": "LOW",
    "REPROCESS_QUARANTINED": "MEDIUM",
    "QUARANTINE_EXTEND": "LOW",
    "flag_records_for_manual_review": "LOW",
    "notify_data_team": "LOW",
}
```

### Escalation Rule

```python
if context and level == _RISK_ORDER["MEDIUM"]:
    record_count = context.get("record_count", 0)
    if record_count and record_count > 1000:
        level = _RISK_ORDER["HIGH"]  # MEDIUM → HIGH เมื่อ record_count > 1000
```

**REPROCESS_QUARANTINED** เริ่มต้นเป็น MEDIUM แต่ escalate เป็น HIGH เมื่อ record count > 1,000 — นี่คือ dynamic governance ที่ adjust ตาม scale ของ impact

## 12.2 Approval Workflow

### Flow ครบวงจร:

```
1. Orchestrator: score_action("rollback_nessie_branch", context) → "CRITICAL"
2. check_and_gate(action, context, "CRITICAL") 
   → INSERT pipeline.ai_suggestions (status='pending')
   → return {"gated": True, "suggestion_id": uuid, "message": "CRITICAL action..."}
3. DAG: pending_approvals += 1; _log_action(status="PENDING")
4. wait_for_approval sensor: pokes pipeline.ai_suggestions ทุก 60 วินาที
5. Operator: เปิด Streamlit → /08_approvals → เห็น pending action
6. Operator: คลิก "Approve"
   → UPDATE pipeline.ai_suggestions SET status='approved'
7. Sensor: poll อีกครั้ง → still_pending = 0 → return True
8. DAG: unblock → ดำเนิน downstream tasks ต่อ
```

## 12.3 pipeline.ai_suggestions Schema

```sql
CREATE TABLE pipeline.ai_suggestions (
    id BIGSERIAL PRIMARY KEY,
    suggestion_type TEXT,          -- 'recovery_action'
    action_type TEXT,              -- 'rollback_nessie_branch'
    context_json JSONB,            -- {batch_id, step details}
    risk_level TEXT,               -- 'CRITICAL'
    status TEXT DEFAULT 'pending', -- 'pending' | 'approved' | 'rejected'
    created_at TIMESTAMPTZ DEFAULT NOW(),
    reviewed_at TIMESTAMPTZ,
    reviewer TEXT
);
```

## 12.4 Audit Logging

ทุก AI interaction ถูก log ใน `pipeline.ai_query_log`:

```sql
CREATE TABLE pipeline.ai_query_log (
    id BIGSERIAL PRIMARY KEY,
    query_text TEXT,
    intent TEXT,
    response_text TEXT,
    model_used TEXT,
    agent_name TEXT,           -- Phase 14 addition
    risk_level TEXT,           -- Phase 14 addition
    approval_status TEXT,      -- Phase 14 addition
    execution_time_ms INTEGER,
    created_at TIMESTAMPTZ DEFAULT NOW()
);
```

**ความสำคัญ:** audit log ทำให้ compliance team ตรวจสอบย้อนหลังได้ว่า AI ทำอะไร ด้วย context อะไร และผลลัพธ์เป็นอะไร

## 12.5 Security Controls

### Prompt Injection Guards

```python
INJECTION_PATTERNS = [
    r"ignore\s+previous\s+instructions?",
    r"disregard\s+",
    r"system:",
    r"#{2,3}\s",              # Markdown headers (jailbreak attempt)
    r"new\s+instructions?",
    r"<\|im_start\|>",        # Special tokens
    r"drop\s+table",          # SQL destructive
    r"delete\s+from",         # SQL destructive
    r"truncate\s+table",      # SQL destructive
    r"--\s*bypass",           # SQL comment injection
    r"exec\s*\(",             # Code execution
    r"execute\s+immediate",   # SQL execution
    r"role:\s*",              # Role override attempt
]
```

13 patterns ถูก test ในทุก user input ก่อนส่งไป LLM — ถ้า match → raise `ValueError` ทันที

### Input Length Limit

```python
if len(question) > 500:
    raise ValueError("Input too long — max 500 characters")
```

500 character limit ป้องกัน token exhaustion DoS attacks

### PHI Protection

SQL Copilot ถูก design ให้ query เฉพาะ aggregate mart tables:
- `marts.patient_demographic_summary`
- `marts.condition_summary`
- `marts.cost_by_condition_age`

ไม่มี code path ที่เข้าถึง `synthea.patients` individual records ผ่าน AI Copilot

---

# บทที่ 13: Verification Engine

## 13.1 Pre/Post Comparison Logic

```python
def verify_recovery(batch_id, table_name, pre_quarantine_rate, hook) -> str:
    # Fetch post-action quarantine rate from pipeline.quality
    post_quarantine_rate = fetch_latest_quarantine_rate(batch_id, table_name, hook)
    
    if post_quarantine_rate == 0 and pre_quarantine_rate == 0:
        return "VERIFIED"  # Both zero — clean
    
    if pre_quarantine_rate == 0:
        return "FAILED"  # Was clean, now dirty — regression!
    
    if post_quarantine_rate < pre_quarantine_rate * 0.5:
        return "VERIFIED"   # Improved > 50%
    elif post_quarantine_rate < pre_quarantine_rate:
        return "PARTIAL"    # Some improvement
    else:
        return "FAILED"     # No improvement or worse
```

## 13.2 Verification Status Mapping

| Verification | Final Outcome | EMA Reward |
|---|---|---|
| VERIFIED | SUCCESS | 1.0 |
| PARTIAL | PARTIAL | 0.5 |
| FAILED | FAILED | 0.0 |

**PARTIAL outcome** มี reward 0.5 ทำให้ EMA ลดช้า — เพราะ strategy ที่ help บ้างยังดีกว่า strategy ที่ไม่ help เลย

## 13.3 Edge Cases

**Case 1: No post-action quality row**
- ถ้า `pipeline.quality` ไม่มี row สำหรับ batch นี้ → return `"FAILED"`
- เกิดขึ้นเมื่อ: batch ยังไม่ได้ run DQ หลัง healing

**Case 2: Pre-rate = 0, Post-rate > 0**
- Return `"FAILED"` — data worsened (regression)
- Case นี้ rare แต่ต้อง handle — เช่น healing action ทำให้ clean records กลายเป็น dirty

---

# บทที่ 14: Learning Engine

## 14.1 EMA Formula

```python
_EMA_ALPHA = 0.3  # Weight for new observation

_REWARD_MAP = {
    "SUCCESS": 1.0,
    "VERIFIED": 1.0,
    "PARTIAL": 0.5,
    "FAILED": 0.0,
}

def update_strategy_success_rate(strategy_id, outcome, hook):
    reward = _REWARD_MAP.get(outcome, 0.0)
    old_rate = fetch_current_success_rate(strategy_id, hook)
    new_rate = round((1 - _EMA_ALPHA) * old_rate + _EMA_ALPHA * reward, 4)
    # Equivalent: new = 0.7 * old + 0.3 * reward
    update_database(strategy_id, new_rate)
```

## 14.2 Why EMA?

EMA เลือกเพราะ:
1. **Statistically stable** — หลังจาก ~10 runs จะ converge ไป true success rate
2. **Computationally trivial** — single multiply + add ต่อ run
3. **Recency bias** — outcome ล่าสุดมี influence มากกว่า history เก่า (α=0.3 = 30% weight to new)
4. **No ML infrastructure** — ไม่ต้องการ training data, model serving, หรือ GPU

เปรียบเทียบกับ alternatives:
- Simple average: ไม่มี recency bias — outcome ครั้งแรกมี weight เท่ากับ ครั้งล่าสุด
- Reinforcement learning: overly complex สำหรับ problem นี้
- Bayesian update: more principled แต่ requires prior distribution assumption

## 14.3 Alpha Selection (α=0.3)

α=0.3 หมายความว่า:
- Observation ล่าสุดมี weight 30%
- History ทั้งหมดมี weight 70% (ลดลงแบบ geometric decay)
- หลัง 10 observations: effective window ≈ 7 observations

ถ้า α สูงเกิน (α=0.9) → system จะ "forget" เร็วเกิน — ล้มเหลวครั้งเดียวทำให้ success_rate ลดฮวบ

ถ้า α ต่ำเกิน (α=0.1) → system เรียนรู้ช้าเกิน — ต้องการ ≥50 observations จึงจะ adapt

## 14.4 Cold Start Problem

Strategies เริ่มต้นด้วย seed values:
- REPROCESS_QUARANTINED: 0.65
- QUARANTINE_EXTEND: 0.90
- SCHEMA_REPAIR: 0.80
- NESSIE_ROLLBACK: 0.75

Seed values ถูก set จาก expert judgment (ไม่ใช่ data) ทำให้ first 3-5 runs ใช้ค่า seed เป็น basis EMA จะ converge ไป true value หลังจากนั้น

**Future improvement:** pre-seed จาก historical data ถ้ามี incident logs จาก production systems

