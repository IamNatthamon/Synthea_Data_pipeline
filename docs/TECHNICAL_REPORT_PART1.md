# AI-Powered Agentic Self-Healing Data Platform
## รายงานทางเทคนิคระดับ Thesis — ฉบับสมบูรณ์

**Autonomous Data Quality, AI Agents, Governance, Lakehouse และ Recovery Platform**

| รายการ | รายละเอียด |
|---|---|
| ชื่อโปรเจกต์ | AI-Powered Agentic Self-Healing Data Platform |
| ผู้เขียน | Natthamon Bunhai |
| Version | 1.0 (Phase 0–15 Complete) |
| วันที่ | 23 มิถุนายน 2026 |
| สถานะ | Production-Ready Demo |
| License | MIT |

---

# EXECUTIVE SUMMARY

## ปัญหาที่แก้ไข

ระบบ healthcare data pipeline แบบดั้งเดิมสามารถ **ตรวจจับ** ปัญหาคุณภาพข้อมูลได้ แต่หยุดอยู่แค่ตรงนั้น — วิศวกรต้องเข้ามา investigate ด้วยตนเอง, แก้ไข data ด้วยมือ, และไม่มีการเรียนรู้จาก incident เพื่อป้องกันในอนาคต วงจรนี้ซ้ำๆ ทุกครั้งที่ pipeline ล้มเหลว

## Vision ของ Platform

Platform นี้ถูกสร้างขึ้นเพื่อเปลี่ยน data quality failure จาก **manual incident** ให้กลายเป็น **automated self-healing lifecycle** โดยมี AI agents เป็นตัวขับเคลื่อน ทุก failure มี lifecycle ที่สมบูรณ์: ตรวจจับ → วินิจฉัย → เลือก strategy → ดำเนินการ → verify → เรียนรู้

## Core Innovation

1. **Self-Healing Engine** — 9-step lifecycle ที่ deterministic, auditable, และ rollback-capable
2. **Multi-Agent AI System** — 8 agents ทำงานร่วมกันภายใต้การ orchestrate ของ PlannerAgent
3. **Hybrid RAG** — 206 embeddings จาก 7 knowledge sources ช่วยให้ AI ตอบคำถามด้วย context จริง
4. **EMA Learning Engine** — ทุก strategy เรียนรู้จาก outcome ด้วย Exponential Moving Average (α=0.3)
5. **4-Tier Governance Gate** — CRITICAL actions ต้องรอ human approval ก่อนดำเนินการ
6. **Iceberg Lakehouse + Nessie** — Git-like data versioning รองรับ time-travel และ rollback

## Engineering Outcomes

- DQ Score: **99.99%** บน batch ที่มี corruption จริง
- Self-Healing TTD: **~53 วินาที** จาก DAG trigger ถึง incident creation
- Self-Healing TTR: **< 2 วินาที** จาก incident creation ถึง resolution
- RAG Retrieval Similarity: **0.737** (top result)
- 13 Iceberg tables, 4 Nessie branches, 206 embeddings, 190 Knowledge Graph nodes
- **Zero paid dependencies** — 100% open-source

---

# ABSTRACT

**Research Motivation:** ข้อมูลสุขภาพที่มีคุณภาพต่ำส่งผลกระทบโดยตรงต่อการตัดสินใจทางการแพทย์ แต่ส่วนใหญ่ขององค์กรยังพึ่งพาการแก้ไข data quality failure ด้วยมือ ซึ่งช้า, เกิด error ง่าย, และไม่มีการเรียนรู้ระยะยาว

**Problem Statement:** จะออกแบบ data platform อย่างไรให้สามารถ detect, diagnose, repair, และ learn จาก data quality failures โดยอัตโนมัติ พร้อมทั้งรักษา governance และ audit trail ที่สมบูรณ์?

**Methodology:** สร้าง end-to-end platform บน open-source stack (Airflow, Spark, Iceberg, PostgreSQL, Ollama) โดยผสาน deterministic rule-based healing engine เข้ากับ multi-agent LLM system และ hybrid RAG architecture

**Implementation:** 16 phases ครอบคลุม infrastructure, data processing, AI/ML, lakehouse, governance, และ chaos engineering ทดสอบด้วย Synthea synthetic healthcare dataset

**Results:** Platform สามารถ detect failures ใน 53 วินาที, resolve ภายใน 2 วินาที, และ EMA learning engine แสดง live strategy adaptation จาก 0.75 → 0.878 → 0.614 ใน 3 runs จริง

**Conclusions:** การรวม deterministic healing engine กับ AI augmentation และ governance gate ทำให้ได้ platform ที่ both safe และ autonomous — ไม่ต้องเลือกระหว่างสองสิ่งนี้

---

# สารบัญ

| บทที่ | หัวข้อ | หน้า |
|---|---|---|
| 1 | บทนำ — Healthcare Data Challenges | - |
| 2 | Problem Analysis — Traditional Pipeline Failures | - |
| 3 | Platform Vision | - |
| 4 | Solution Overview | - |
| 5 | Technology Stack | - |
| 6 | End-to-End Architecture | - |
| 7 | Airflow Orchestration Layer | - |
| 8 | Data Quality Engine | - |
| 9 | Self-Healing Engine | - |
| 10 | Root Cause Analysis Engine | - |
| 11 | Recovery Strategy Engine | - |
| 12 | Governance Engine | - |
| 13 | Verification Engine | - |
| 14 | Learning Engine | - |
| 15 | AI Architecture Overview | - |
| 16 | Multi-Agent System | - |
| 17 | Hybrid RAG System | - |
| 18 | Knowledge Graph | - |
| 19 | Text-to-SQL Copilot | - |
| 20 | Enterprise Catalog | - |
| 21 | Data Warehouse Design | - |
| 22 | Spark Processing Layer | - |
| 23 | Lakehouse Architecture | - |
| 24 | Iceberg Implementation | - |
| 25 | Nessie Versioning | - |
| 26 | Amoro Optimization | - |
| 27 | Monitoring System | - |
| 28 | Observability | - |
| 29 | Chaos Engineering | - |
| 30 | Streamlit Operations Center | - |
| 31 | Security & Governance | - |
| 32 | Validation & Testing | - |
| 33 | Results | - |
| 34 | Lessons Learned | - |
| 35 | Limitations | - |
| 36 | Future Roadmap | - |
| 37 | Conclusion | - |
| Appendices | A–P | - |

---

# บทที่ 1: บทนำ

## 1.1 Healthcare Data Challenges

ระบบข้อมูลสุขภาพมีความซับซ้อนที่ไม่มีใน domain อื่น: ข้อมูลถูก ingest จากหลาย upstream systems พร้อมกัน — Electronic Health Records (EHR), ระบบ lab, insurance claims, pharmacy feeds — แต่ละ system มี schema convention, quality standard, และ failure mode ที่แตกต่างกัน

Platform นี้ใช้ **Synthea** เป็น synthetic healthcare data generator ซึ่งสร้างข้อมูลที่มีโครงสร้างสมจริง: ผู้ป่วย (patients), เงื่อนไขทางการแพทย์ (conditions), การพบแพทย์ (encounters), ยา (medications), และค่าสังเกต (observations)

### ตารางข้อมูลหลัก 5 ตาราง

| ตาราง | ความหมาย | ปริมาณ (batch_corrupt) | ความสัมพันธ์ |
|---|---|---|---|
| `patients` | ข้อมูลผู้ป่วย (demographics) | 1,175 records | Primary entity |
| `encounters` | การพบแพทย์แต่ละครั้ง | 3,510 records | FK → patients |
| `conditions` | โรคที่วินิจฉัย | 554 records | FK → patients, encounters |
| `medications` | ยาที่ได้รับ | 2,005 records | FK → patients, encounters |
| `observations` | ค่าวัด (HR, BP, weight) | 8,016 records | FK → patients, encounters |

### ปัญหาที่พบในระบบจริง

| ปัญหา | ผลกระทบในระบบ |
|---|---|
| Required fields เป็น null | Downstream mart queries คืนผลผิดโดยไม่แสดง error |
| Schema drift จาก upstream | ไม่มี automated detection — วิศวกรรู้จาก analyst เท่านั้น |
| Duplicate records จาก ETL retry | Business decisions ถูกทำบน inflated patient counts |
| Referential integrity breaks | Gold-layer dashboards แสดง orphaned records โดยไม่มี context |
| Manual incident triage | On-call engineers เสียเวลาหลายชั่วโมงต่อ pipeline run |
| ไม่มี audit trail | Compliance teams ไม่สามารถ trace ได้ว่า record ถูกแก้ไขเมื่อใดและทำไม |

## 1.2 Data Reliability Problems

### Root Causes ของ Healthcare Pipeline Failures

**1. Schema Evolution Without Contract**
Source systems อัปเกรดโดยไม่แจ้ง consumer — column rename, type change, หรือ new required field สร้าง failure ที่ไม่ถูกตรวจจับจนกว่า data จะเข้าไปใน warehouse แล้ว

**2. Batch Processing Without Transactional Safety**
เมื่อ batch ล้มเหลวกลางคัน บาง records อาจถูก insert แล้วในขณะที่อีกส่วนยังไม่ได้ insert ทำให้เกิด partial state ที่ยากต่อการ debug

**3. Referential Integrity in Multi-Table Pipelines**
ลำดับการ load table มีความสำคัญ: ถ้า `encounters` ถูก load ก่อน `patients` จะเกิด FK violation เสมอ Platform ต้องมี topological ordering และ relationship checking

**4. Data Volume Anomalies**
Volume spike หรือ drop ที่ผิดปกติบ่งชี้ปัญหาที่ upstream: ระบบ reprocess ซ้ำ, ETL timeout, หรือ source filter change

## 1.3 Project Objectives

โปรเจกต์นี้มีวัตถุประสงค์ 5 ข้อหลัก:

1. **Autonomous Detection** — ตรวจจับ data quality failures ทุกประเภทโดยอัตโนมัติในทุก batch run
2. **Intelligent Diagnosis** — วินิจฉัย root cause ด้วย deterministic engine ที่ reproducible และ explainable
3. **Automated Recovery** — ดำเนินการ recovery action โดยอัตโนมัติภายใต้ risk governance
4. **Continuous Learning** — ปรับปรุง strategy effectiveness ด้วย EMA learning จากทุก outcome
5. **Operational Visibility** — ให้ operator มองเห็น platform state แบบ real-time ผ่าน Streamlit UI และ AI Copilot

## 1.4 Project Scope

**In Scope:**
- Synthea CSV ingestion pipeline (5 tables)
- 26 DQ rules across all tables
- Self-healing engine (RCA → Strategy → Execute → Verify → Learn)
- Multi-agent AI system (8 agents)
- Hybrid RAG (206 embeddings, 7 sources)
- Iceberg lakehouse (Bronze/Silver/Gold)
- Nessie git-for-data versioning
- Amoro table optimization
- Enterprise metadata catalog
- Governance & safety controls
- Chaos engineering (5 scenarios)
- Streamlit Operations Center (8 pages)

**Out of Scope:**
- Real-time streaming (Kafka, Flink)
- Production Kubernetes deployment
- Multi-region data replication
- Integration กับ EHR systems จริง

## 1.5 Success Criteria

| KPI | Target | ผลลัพธ์จริง | สถานะ |
|---|---|---|---|
| DQ Score | ≥ 95% | 99.99% | ✅ |
| Self-Healing TTD | < 120s | ~53s | ✅ |
| Self-Healing TTR | < 300s | < 2s | ✅ |
| RAG Similarity | ≥ 0.60 | 0.737 | ✅ |
| Recovery Success Rate | ≥ 60% | > 60% | ✅ |
| Paid Dependencies | 0 | 0 | ✅ |

---

# บทที่ 2: Problem Analysis

## 2.1 Traditional Data Pipeline Failure Modes

### The Detect-and-Stop Pattern

Pipeline แบบดั้งเดิมมีรูปแบบที่ชัดเจน:
```
Ingest → Validate → FAIL → Alert Engineer → (Manual Investigation) → (Manual Fix) → Re-run
```

ปัญหาของ pattern นี้คือทุกขั้นตอนหลัง FAIL ต้องใช้ human intervention ไม่มีการเรียนรู้ ไม่มี audit trail ที่สมบูรณ์ และ MTTR (Mean Time to Recovery) ขึ้นอยู่กับความพร้อมของ on-call engineer

### ประเภทของ Failure ที่พบใน Synthea Pipeline

#### 2.1.1 Missing Required Fields (missing_required_field)

**สาเหตุ:** ETL mapping error, source truncation, หรือ schema change ที่เพิ่ม required field โดยไม่อัปเดต upstream exporter

**ตัวอย่างจริง:** batch_corrupt มี 12 patients ที่ไม่มี `FIRST` name และ 10 คนที่ไม่มี `LAST` name

**ผลกระทบ:** `JOIN` operations ใน mart queries อาจคืน empty string แทนชื่อจริง, analytics ทำงานผิดพลาดแบบ silent

#### 2.1.2 Invalid Date Format (invalid_date)

**สาเหตุ:** Source system เปลี่ยน date format — เช่น จาก `YYYY-MM-DD` เป็น `DD/MM/YYYY` — โดยไม่มีการแจ้ง

**ตัวอย่างจริง:** batch_corrupt มี 6 records ที่มี date format `DD/MM/YYYY` ซึ่ง pandas `pd.to_datetime()` ไม่ parse

**ผลกระทบ:** Date-based filtering ใน mart queries (`WHERE birthdate < '1950-01-01'`) ให้ผลผิด

#### 2.1.3 Schema Drift (invalid_gender)

**สาเหตุ:** Source system เปลี่ยน column name หรือ valid value set — เช่น เพิ่ม gender value ใหม่นอกเหนือจาก M/F

**ตัวอย่างจริง:** chaos simulator `inject_schema_drift()` rename `GENDER` → `SEX`

**ผลกระทบ:** Required column validation fail ทำให้ทั้ง batch ถูก reject โดยไม่มี graceful degradation

#### 2.1.4 Referential Integrity Violations (orphan_record)

**สาเหตุ:** Out-of-order loading, missing parent records, หรือ parent records ถูกลบโดย error

**ตัวอย่างจริง:** batch_corrupt มี 6 encounters ที่ reference patient IDs ที่ไม่มีใน patients table

**ผลกระทบ:** CASCADE DELETE risks, mart aggregations นับ encounter โดยไม่มี patient context

#### 2.1.5 Data Volume Anomalies

**สาเหตุ:** Source system reprocess ทำให้ volume spike, หรือ ETL timeout ทำให้ volume drop

**ตัวอย่างจริง:** medications table ใน batch_corrupt มี quarantine rate 96.2% เพราะ corruption ถูก inject ระดับรุนแรง

## 2.2 Operational Bottlenecks

### Manual Investigation Cost

| กิจกรรม | เวลาเฉลี่ย (manual) | เวลาด้วย Platform |
|---|---|---|
| Failure detection | 5-30 นาที (monitoring check) | ~53 วินาที |
| Root cause identification | 1-4 ชั่วโมง | < 1 วินาที |
| Strategy selection | 30-60 นาที | < 1 วินาที |
| Recovery execution | 2-8 ชั่วโมง | < 2 วินาที |
| Verification | 30-60 นาที | < 1 วินาที |
| Documentation | 30-60 นาที | Automatic (audit log) |

### Business Impact ของ Bad Data

ใน healthcare domain ข้อมูลที่ผิดพลาดไม่ใช่แค่ inefficiency — มัน affect clinical decisions โดยตรง:
- Patient count ที่เกินจริงจาก duplicates ทำให้ resource allocation ผิดพลาด
- Orphan records ใน conditions table ทำให้ disease prevalence statistics เบี่ยงเบน
- Missing observation values ทำให้ population health analytics incomplete

## 2.3 Cost of Bad Data

Industry study ประมาณว่า organizations เสียเงินเฉลี่ย **$12.9 million ต่อปี** จาก poor data quality (Gartner, 2023) ใน healthcare ตัวเลขนี้สูงกว่าเนื่องจาก:
- Regulatory penalties (HIPAA violations)
- Clinical decision support errors
- Insurance claim rejections
- Audit failures

Platform นี้ address ปัญหานี้ด้วยการทำให้ data quality management เป็น automated, auditable, และ self-improving process

---

# บทที่ 3: Platform Vision

## 3.1 Why This Platform Exists

โปรเจกต์นี้เกิดจาก observation ที่ชัดเจน: **เครื่องมือ data quality ที่มีอยู่ทำได้แค่ตรวจจับ ไม่ได้รักษา**

- Great Expectations: detect แต่ไม่ heal
- Monte Carlo/Anomalo: SaaS, opaque logic, paid subscription
- dbt tests: ทำงานแค่ใน transformation layer
- Custom repair scripts: ไม่มี audit trail, ไม่มี rollback, ไม่มีการเรียนรู้

## 3.2 Platform Philosophy

### Design Principles

Platform นี้ถูกออกแบบตาม principles 4 ข้อ:

**1. Correctness over Performance**
ทุก healing action ต้องถูกต้องก่อน — ไม่มีประโยชน์ถ้า fast แต่ผิด

**2. Explainability over Magic**
ทุก decision ต้องอธิบายได้: ทำไมถึงเลือก strategy นี้, confidence score เท่าไร, action ไหนถูก gate

**3. Safety over Automation**
CRITICAL actions ต้องรอ human approval — automation ต้องอยู่ภายใต้ governance เสมอ

**4. Learning over Static Rules**
ระบบต้องดีขึ้นทุก run — EMA learning engine ทำให้ strategy effectiveness evolve จาก data จริง

### Self-Healing Principles

```
ตรวจจับ → ไม่เงียบ ทุก failure ต้องสร้าง incident record
วินิจฉัย → ไม่เดา ใช้ deterministic rule-based RCA
ดำเนินการ → ไม่รีบ ผ่าน governance gate ก่อนทุกครั้ง
ตรวจสอบ → ไม่เชื่อตัวเอง ต้อง compare pre/post quality metrics
เรียนรู้ → ไม่ลืม ทุก outcome อัปเดต EMA success rate
```

## 3.3 Long-Term Vision

Platform นี้ถูกออกแบบให้ evolve ใน 3 ทิศทาง:

**ระยะสั้น (1-2 ปี):** Kubernetes deployment, real-time streaming (Kafka), cloud-native storage (S3, GCS)

**ระยะกลาง (3-5 ปี):** Multi-tenant platform, automated governance policy generation, federated learning across organizations

**ระยะยาว (5+ ปี):** Fully autonomous data operations — platform สามารถ provision infrastructure, negotiate SLAs, และ predict failures ก่อนที่จะเกิด

---

# บทที่ 4: Solution Overview

## 4.1 High-Level Architecture

Platform แบ่งออกเป็น 7 layers หลัก:

```
┌─────────────────────────────────────────────────────────┐
│  Layer 7: Streamlit Operations Center (Port 8501)       │
│  Dashboard / AI Copilot / Monitoring / Incidents /      │
│  Recovery / Catalog / Lineage / Approvals               │
├─────────────────────────────────────────────────────────┤
│  Layer 6: Multi-Agent AI System                         │
│  Planner → Health → RCA → Impact →                     │
│  Recovery → SQL → Catalog → Governance                  │
├────────────────┬───────────────┬────────────────────────┤
│  Hybrid RAG    │ Knowledge     │  Self-Healing Core     │
│  (pgvector)    │ Graph(NetworkX│  (Healing Engine)      │
│  206 embeds    │ + PostgreSQL) │  9-step lifecycle      │
├────────────────┴───────────────┴────────────────────────┤
│  Layer 4: Governance & Safety                           │
│  Risk Scorer / Approval Gate / Audit Logger             │
├─────────────────────────────────────────────────────────┤
│  Layer 3: Data Processing                               │
│  Airflow DAG / Spark ETL / DQ Engine / Mart Builders   │
├─────────────────────────────────────────────────────────┤
│  Layer 2: Storage                                       │
│  PostgreSQL Warehouse / Iceberg Lakehouse / MinIO       │
│  Nessie Catalog / Amoro Optimizer                       │
├─────────────────────────────────────────────────────────┤
│  Layer 1: Infrastructure                                │
│  Docker Compose / Redis / Mailpit / Marquez/OpenLineage │
└─────────────────────────────────────────────────────────┘
```

## 4.2 Platform Layers และ Responsibilities

### Layer 1: Infrastructure

**Docker Compose** เป็น deployment mechanism หลัก โดยแบ่งออกเป็น 2 compose files:

- `docker-compose.yaml` — Airflow stack (scheduler, worker, apiserver, triggerer), PostgreSQL 16, Redis 7.2, Mailpit, Streamlit
- `docker-compose.lakehouse.yaml` — Spark-Iceberg, Nessie, MinIO, Amoro AMS, Marquez

ทุก service ใช้ `lakehouse_net` bridge network ทำให้ communicate ด้วย service name แทน IP address

**Redis 7.2** ทำหน้าที่เป็น Celery broker สำหรับ Airflow CeleryExecutor — worker tasks ถูก queue ใน Redis และ execute ใน airflow-worker container

**Mailpit** เป็น local SMTP server สำหรับ test email notifications ก่อน production deployment

### Layer 2: Storage

**PostgreSQL 16** เป็น central persistence store สำหรับทุกอย่าง: warehouse tables, pipeline metadata, RAG embeddings, knowledge graph, governance audit log, และ EMA strategy learning

**MinIO** เป็น S3-compatible object storage สำหรับ Iceberg data files ใช้ named volume `minio-data` เพื่อให้ data persist ข้าม container restart

**Iceberg + Nessie** จัดการ table format และ catalog versioning สำหรับ lakehouse layer

### Layer 3: Data Processing

**Airflow DAG** (`01_self_healing.py`) orchestrate ทั้ง pipeline ตั้งแต่ CSV ingestion จนถึง warehouse loading และ self-healing

**Spark** ทำ Bronze→Silver→Gold transformation และ mart generation

**DQ Engine** (26 rules) validate ทุก batch ก่อน warehouse load

### Layer 4: Governance & Safety

**Risk Scorer** classify ทุก action เป็น LOW/MEDIUM/HIGH/CRITICAL และ **Approval Gate** block CRITICAL actions จนกว่า human จะ approve ผ่าน Streamlit

### Layer 5: AI Components

**Hybrid RAG** ใช้ pgvector cosine similarity เพื่อ retrieve relevant context สำหรับทุก AI query

**Knowledge Graph** ใช้ Marquez lineage + NetworkX BFS เพื่อ trace downstream impact ของ any failure

**Self-Healing Engine** เป็น deterministic 9-step lifecycle ที่ไม่ใช้ LLM เพื่อความ reliability

### Layer 6: Multi-Agent System

**8 specialized agents** ทำงานภายใต้ PlannerAgent coordinator ทุก agent ใช้ lazy imports และ RAG augmentation

### Layer 7: Operations Center

**8-page Streamlit UI** ให้ operator มองเห็น platform state แบบ real-time และ interact กับทุกส่วนของ platform

## 4.3 Data Flow Analysis

```
Synthea CSV (input/batch_id/*.csv)
    ↓ Airflow: prepare_batch → load_tables → validate_schema
    ↓ Airflow: diagnose_and_heal_tables (Field validation + Date parsing + Gender check)
    ↓ Airflow: check_relationships (FK orphan detection)
    ↓ Airflow: write_quality_reports → write_batch_health_summary
    ↓ Airflow: write_metadata_to_postgres (pipeline.runs, pipeline.quality, pipeline.quarantine)
    ↓ Airflow: run_self_healing (RCA → Strategy → Execute → Verify → Learn)
    ↓ Airflow: wait_for_approval (sensor — poke every 60s, timeout 1h)
    ↓ Airflow: load_patients/conditions/encounters/medications/observations → PostgreSQL warehouse
    ↓ Spark: Bronze layer (raw copy from PostgreSQL)
    ↓ Spark: Silver layer (validated + transformed)
    ↓ Spark: Gold layer (business marts)
    ↓ Nessie: branch promotion dev → qa → prod
    ↓ Amoro: compaction + snapshot expiry
    ↓ RAG Indexer: embed pipeline state → pipeline.embeddings
    ↓ Knowledge Graph Builder: Marquez lineage → graph_nodes + graph_edges
    ↓ Monitoring: health score → pipeline.pipeline_health
    ↓ Streamlit: real-time operational visibility
```

---

# บทที่ 5: Technology Stack

## 5.1 Apache Airflow 3.2.2

**Purpose:** Workflow orchestration engine สำหรับ DAG-based pipeline execution

**Role ใน Platform:** Airflow เป็น entry point ของ data flow ทั้งหมด — ทุก batch processing เริ่มจาก DAG trigger และทุก task ใน pipeline ถูก define เป็น Airflow tasks ที่มี dependency graph ชัดเจน

**Architecture ที่ใช้:** CeleryExecutor กับ Redis broker
- `airflow-scheduler`: สร้าง task instances และ monitor DAG states
- `airflow-worker`: execute tasks ใน worker processes
- `airflow-apiserver`: REST API + Web UI (port 8080)
- `airflow-triggerer`: handle deferred tasks (wait_for_approval sensor)

**Design Decisions:**
- **ทำไมไม่ใช้ LocalExecutor?** CeleryExecutor รองรับ horizontal scaling — สามารถเพิ่ม workers โดยไม่ modify DAG code
- **ทำไมใช้ Airflow แทน Prefect/Dagster?** Airflow มี ecosystem ที่ mature ที่สุด, operator/hook library กว้างที่สุด, และ community ใหญ่สุด
- **Airflow 3.x เปลี่ยนอะไร?** Task SDK ใหม่ (`from airflow.sdk import dag, task`), improved UI, better XCom handling

**Sensor Design:** `wait_for_approval` เป็น `@task.sensor` ที่ `poke_interval=60, timeout=3600, execution_timeout=None` — execution_timeout=None สำคัญมาก เพราะ default_args ตั้ง execution_timeout=10 นาที ซึ่งจะ override sensor timeout=1 ชั่วโมงถ้าไม่ระบุ

## 5.2 Apache Spark 3.5 (tabulario/spark-iceberg)

**Purpose:** Distributed data processing engine สำหรับ Bronze→Silver→Gold ETL และ DQ framework

**Role ใน Platform:** Spark ทำหน้าที่ transform data จาก PostgreSQL warehouse ไปเป็น Iceberg tables บน MinIO โดยผ่าน 3 layers

**ทำไมใช้ tabulario/spark-iceberg image:** Image นี้ pre-built มา Iceberg JARs และ configuration ครบ ไม่ต้อง manage JARs เอง รองรับ REST catalog (Nessie)

**Spark Submit Pattern:**
```bash
docker exec spark-iceberg bash -c \
  "PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip:/home/iceberg \
   python /home/iceberg/spark/lakehouse_main.py"
```

## 5.3 PostgreSQL 16 + pgvector 0.7

**Purpose:** Primary database สำหรับ warehouse, metadata, vector store, และ knowledge graph

**Role ใน Platform:** PostgreSQL ทำงานหลายบทบาทพร้อมกันใน platform นี้:
1. **Warehouse** — `synthea.*` schema เก็บ 5 healthcare tables
2. **Pipeline Metadata** — `pipeline.*` schema เก็บ runs, quality, quarantine, incidents, strategies
3. **Vector Store** — `pipeline.embeddings` (vector(768)) สำหรับ RAG
4. **Knowledge Graph** — `pipeline.graph_nodes` + `pipeline.graph_edges`
5. **Enterprise Catalog** — `catalog.*` schema (5 tables)
6. **Nessie Backend** — Nessie ใช้ PostgreSQL เก็บ branch/tag metadata ผ่าน JDBC

**pgvector Extension:**
```sql
CREATE EXTENSION IF NOT EXISTS vector;
-- Column definition:
embedding vector(768)
-- Cosine similarity query:
1 - (embedding <=> %s::vector) AS similarity
ORDER BY embedding <=> %s::vector
```

**ทำไม 768 dimensions:** nomic-embed-text model output 768-dim vectors เป็น fixed dimension ไม่สามารถปรับได้

**Connection Pool Design:**
```
ReadonlyConnection  — ใช้สำหรับ AI agents, RAG retriever (ป้องกัน accidental write)
WriteConnection     — ใช้สำหรับ RAG indexer, catalog seeder (explicit write intent)
PostgresHook        — ใช้ใน Airflow DAG tasks เท่านั้น
```

## 5.4 Redis 7.2

**Purpose:** Message broker สำหรับ Airflow CeleryExecutor

**Role:** Redis เก็บ task queue สำหรับ Celery workers ทุก `@task` ใน DAG ถูก serialize เป็น message, queued ใน Redis, และ consumed โดย airflow-worker

**ทำไมไม่ใช้ RabbitMQ:** Redis ง่ายกว่า, overhead น้อยกว่า, และ Airflow รองรับ first-class

## 5.5 MinIO

**Purpose:** S3-compatible object storage สำหรับ Iceberg data files

**Role:** ทุก Iceberg table ถูก store เป็น Parquet files บน MinIO bucket `warehouse` ใน path pattern:
```
s3a://warehouse/
  ├── bronze/
  │   ├── patients/data/*.parquet
  │   ├── conditions/...
  │   └── ...
  ├── silver/
  └── gold/
```

**Critical Lesson:** MinIO ต้องใช้ named Docker volume:
```yaml
volumes:
  minio-data:  # named volume — ป้องกัน data loss ทุก container restart
```
Anonymous volume (`- /data`) ทำให้ data หายทุกครั้งที่ `docker compose down`

## 5.6 Apache Iceberg 1.5

**Purpose:** Open table format สำหรับ ACID lakehouse

**Role:** Iceberg ให้ความสามารถที่ traditional Parquet files ไม่มี:
- **ACID transactions** — MERGE/UPSERT operations แบบ atomic
- **Time travel** — query data ณ snapshot ใดก็ได้
- **Schema evolution** — เพิ่ม/ลบ column โดยไม่ต้อง rewrite data
- **Partition evolution** — เปลี่ยน partition strategy โดยไม่ต้อง migrate data

**13 Iceberg Tables:**

| Layer | Tables |
|---|---|
| Bronze (5) | patients, conditions, encounters, medications, observations |
| Silver (5) | patients_clean, conditions_clean, encounters_clean, medications_clean, observations_clean |
| Gold (3) | patient_demographic_summary, condition_summary, cost_by_condition_age |

## 5.7 Apache Nessie 0.99

**Purpose:** Git-like catalog สำหรับ Iceberg table versioning

**Role:** Nessie เป็น "git for data" — ทุก Iceberg operation (CREATE TABLE, INSERT, MERGE) เป็น commit บน branch ทำให้:
- สร้าง branch `dev`, `qa`, `prod` แต่ละ branch มี independent table state
- สามารถ promote changes dev → qa → prod เหมือน code deployment
- สามารถ rollback branch ไป previous commit hash เพื่อ undo bad data

**JDBC Persistence:** Nessie ต้องตั้งค่า `NESSIE_VERSION_STORE_TYPE=JDBC` ถ้าไม่ตั้งจะใช้ `IN_MEMORY` ซึ่งหาย data ทุก restart:
```yaml
NESSIE_VERSION_STORE_TYPE: JDBC
NESSIE_VERSION_STORE_JDBC_DATASOURCE_URL: jdbc:postgresql://postgres:5432/airflow
```

## 5.8 Apache Amoro (AMS) 0.8.1

**Purpose:** Arctic Table Management Service สำหรับ Iceberg table optimization

**Role:** Amoro จัดการ lifecycle ของ Iceberg tables แบบ automated:
- **Compaction** — รวม small Parquet files เป็น large files เพื่อ reduce metadata overhead
- **Snapshot Expiration** — ลบ old snapshots ที่ไม่ต้องการแล้วเพื่อประหยัด storage
- **Orphan File Cleanup** — ลบ data files ที่ไม่มี snapshot reference

**Nessie Integration:** Amoro ต้องมี Nessie extension JARs:
```
config/amoro/jars/
  ├── iceberg-nessie-1.6.1.jar
  └── nessie-client/model/versioned-spi-0.77.1.jar
```

## 5.9 Marquez + OpenLineage

**Purpose:** Data lineage tracking และ job provenance

**Role:** Marquez รับ OpenLineage events จาก Spark jobs และ Airflow tasks แล้ว store ใน lineage graph ที่ query ได้ผ่าน REST API

**Integration:** Platform ใช้ Marquez REST API เพื่อ fetch job/dataset nodes แล้ว build knowledge graph ใน PostgreSQL สำหรับ BFS traversal

**Namespace:** ทุก lineage event ใช้ namespace `self_healing_synthea` ทำให้ filter ได้ง่าย

**Internal Port Note:** Marquez internal Docker port คือ `5000` ไม่ใช่ `5050` (host mapping) — bug ที่เกิดจาก port confusion นี้ทำให้ lineage builder ล้มเหลวหลาย ชั่วโมง

## 5.10 NetworkX

**Purpose:** Graph data structure และ algorithm library

**Role:** หลังจาก knowledge graph nodes/edges ถูก persist ใน PostgreSQL แล้ว `traversal.py` โหลด graph เข้า NetworkX DiGraph สำหรับ BFS (Breadth-First Search) impact analysis:
```python
graph = nx.DiGraph()
graph.add_edges_from([(source, target) for source, target in edges])
descendants = nx.descendants(graph, start_node)
```

**ทำไม NetworkX แทน graph database (Neo4j):** สำหรับ scale นี้ (190 nodes, 29 edges) in-memory NetworkX เร็วกว่าและ setup ง่ายกว่า Neo4j อย่างมาก

## 5.11 Ollama + Qwen3.5 9B + nomic-embed-text

**Ollama:** Local LLM runtime ที่รันบน Mac host ไม่ใช่ใน Docker — ทุก container เข้าถึงผ่าน `host.docker.internal:11434`

**Qwen3.5 9B:** 
- LLM สำหรับ SQL generation และ natural language answers
- 9 billion parameter model ที่ balance ระหว่าง quality และ speed
- รันได้บน consumer hardware (16GB RAM Mac)
- Free, open-weight, no API key required

**nomic-embed-text:**
- Embedding model สำหรับ RAG vector encoding
- Output: 768-dimension dense vectors
- Cosine similarity ระหว่าง healthcare domain queries อยู่ที่ 0.60-0.66 (ต่ำกว่า generic benchmarks 0.70)

## 5.12 Streamlit

**Purpose:** Python-native web UI framework

**Role:** 8-page Operations Center ที่ให้ operator interact กับทุกส่วนของ platform ผ่าน web browser

**Design:** ทุก Streamlit page ใช้ psycopg2 direct connection แทน PySpark — ทำให้ Streamlit container ไม่ต้องมี JVM และ start เร็วมาก

**ทำไม Streamlit แทน React/Vue:** Streamlit เขียน Python 100% ทำให้ data engineer เขียน UI ได้โดยไม่ต้องเรียน frontend framework

---

# บทที่ 6: End-to-End Architecture

## 6.1 Service Communication Map

```
                    ┌──────────────────────────────────────────┐
                    │           Host Machine (Mac)             │
                    │  Ollama :11434                          │
                    │  (qwen3.5:9b + nomic-embed-text)        │
                    └────────────────┬─────────────────────────┘
                                     │ host.docker.internal
                    ┌────────────────▼─────────────────────────────────────────┐
                    │                    lakehouse_net (Docker bridge)          │
                    │                                                           │
    User Browser ──►│ streamlit:8501                                           │
    Airflow UI   ──►│ airflow-apiserver:8080                                   │
    MinIO Console──►│ minio:9001                                               │
    Amoro UI     ──►│ amoro-ams:1630                                           │
    Marquez UI   ──►│ marquez:3000                                             │
    Mailpit UI   ──►│ mailpit:8025                                             │
    Nessie API   ──►│ nessie:19120                                             │
                    │                                                           │
                    │  airflow-scheduler → redis:6379 → airflow-worker        │
                    │  airflow-worker    → postgres:5432                       │
                    │  spark-iceberg     → nessie:19120                        │
                    │  spark-iceberg     → minio:9000                          │
                    │  spark-iceberg     → postgres:5432                       │
                    │  marquez           → postgres:5432                       │
                    │  amoro-ams         → nessie:19120                        │
                    │  amoro-ams         → minio:9000                          │
                    └──────────────────────────────────────────────────────────┘
```

## 6.2 Dependency Analysis

### Critical Path

```
postgres:5432 (must start first)
    ↓ depends on
airflow-init (run migrations)
    ↓ depends on
airflow-scheduler + airflow-worker (start after init)
    ↓ triggers
DAG runs → PostgreSQL writes + Spark jobs
    ↓ writes to
minio:9000 (via Spark)
    ↓ registered in
nessie:19120 (JDBC → postgres:5432)
    ↓ managed by
amoro-ams:1630
```

### Single Point of Failure

PostgreSQL เป็น SPOF ของ platform นี้ — ถ้า postgres container ล้มเหลว:
- Airflow metadata ไม่พร้อมใช้
- pipeline.* tables ไม่พร้อมใช้
- Nessie catalog ไม่พร้อมใช้ (JDBC backend)
- RAG embeddings ไม่พร้อมใช้

**Mitigation:** ใน production ควรใช้ PostgreSQL HA (replication + failover)

## 6.3 Infrastructure Design

### Docker Volumes

```yaml
volumes:
  postgres-data:     # Airflow metadata + Synthea warehouse + RAG + Nessie catalog
  minio-data:        # Iceberg Parquet files (critical — named volume!)
  redis-data:        # Celery task queue state
```

### Network Security

ทุก service อยู่ใน private Docker bridge network `lakehouse_net` ports ที่ expose สู่ host มีเฉพาะ UI ports (8080, 8501, 9001, 1630, 3000, 8025, 19120)

