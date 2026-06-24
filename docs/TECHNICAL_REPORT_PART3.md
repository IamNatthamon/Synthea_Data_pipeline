# TECHNICAL REPORT — ส่วนที่ 3
# บทที่ 15–22: AI Architecture, Multi-Agent System, RAG, Knowledge Graph, Text-to-SQL, Catalog, Warehouse, Spark

---

# บทที่ 15: AI Architecture Overview

## 15.1 AI Layer Overview

AI layer ของ platform ประกอบด้วย 4 components หลักที่ทำงานร่วมกัน:

```
User Query
    ↓
[1] Intent Detection → classify query type: DATA | PLATFORM | DIAGNOSTIC
    ↓
[2] PlannerAgent → decompose task → route to specialized agents
    ↓
[3] Specialized Agent → execute domain-specific logic + augment with RAG
    ↓
[4] LLM (Qwen3.5 9B via Ollama) → generate natural language response
    ↓
Answer
```

## 15.2 LLM Architecture

**Qwen3.5 9B** รันผ่าน Ollama บน Mac host:

```
User Query → Airflow/Streamlit
    ↓ HTTP POST
http://host.docker.internal:11434/api/generate
{
  "model": "qwen3.5:9b",
  "prompt": "<augmented_prompt>",
  "stream": false,
  "options": {"temperature": 0.1, "top_p": 0.9}
}
    ↓
Raw LLM Response → parse → return to caller
```

**Temperature 0.1:** สำหรับ SQL generation และ factual Q&A ต้องการ deterministic response ไม่ใช่ creative one

## 15.3 Agentic Architecture Design Patterns

Platform ใช้ patterns จาก agentic AI design:

**1. Tool-Use Pattern:** agents เรียกใช้ tool (database queries, healing engine, RAG retrieval) แทนการ generate answer ล้วนๆ

**2. Hierarchical Planning:** PlannerAgent เป็น top-level orchestrator ที่ decompose complex queries

**3. RAG Augmentation:** ทุก agent augment context ด้วย domain knowledge จาก vector store

**4. Graceful Degradation:** ถ้า sub-agent ล้มเหลว → PlannerAgent catch error และ return partial result แทนที่จะ crash

## 15.4 Lazy Import Strategy

```python
class PlannerAgent(BaseAgent):
    def run(self, task):
        # All imports inside method bodies
        from spark.ai.intent_detector import detect_intent
        from spark.agents.registry import get_agent
        ...
```

**ทำไม Lazy Imports?**
- Streamlit container ไม่มี PySpark installed — ถ้า import ที่ top-level จะ fail ทันที
- Circular import prevention — agents reference each other ผ่าน registry
- Startup time reduction — expensive imports เฉพาะเมื่อต้องการ

---

# บทที่ 16: Multi-Agent System

## 16.1 Agent Base Class

```python
class BaseAgent(ABC):
    name: str = "base"
    
    @abstractmethod
    def run(self, task: AgentTask) -> AgentResult:
        pass
    
    def _augment_with_rag(self, query: str, content_type: str = None) -> str:
        from spark.rag.retriever import retrieve_similar
        docs = retrieve_similar(query, content_type=content_type, top_k=3, threshold=0.60)
        if not docs:
            return ""
        context_parts = [f"[{d['content_type']}] {d['content_text']}" for d in docs]
        return "\n".join(context_parts)
```

**`_augment_with_rag()`** เป็น shared method ที่ทุก agent inherit — inject RAG context ก่อนส่งไป LLM

## 16.2 Agent Data Models

```python
@dataclass
class AgentTask:
    task_type: str                    # HEALTH | RCA | IMPACT | RECOVERY | DATA | CATALOG | GOVERNANCE
    inputs: dict                      # task-specific inputs
    task_id: str = field(default_factory=lambda: str(uuid4()))
    parent_task_id: str | None = None # for sub-tasks

@dataclass
class AgentResult:
    task_id: str
    agent_name: str
    outputs: dict = field(default_factory=dict)
    evidence: list = field(default_factory=list)
    confidence: float = 0.5
    status: str = "success"           # success | failed | partial
    error_message: str | None = None
```

## 16.3 PlannerAgent

**Responsibilities:**
- Intent detection และ routing
- FULL_HEALING mode orchestration
- Error handling สำหรับ sub-agent failures

**Two Operation Modes:**

**Mode 1: EXPLAIN**
```python
intent = detect_intent(question)  # DATA | PLATFORM | DIAGNOSTIC
sub_agent = sub_agent_map[intent]  # sql | health | rca
result = self._run_agent(sub_agent, sub_task)
```

**Mode 2: FULL_HEALING**
```python
# Sequential chain:
health_result  = self._run_agent("health", ...)
rca_result     = self._run_agent("rca", ...)
impact_result  = self._run_agent("impact", ...)  # ถ้ามี primary_table
recovery_result = self._run_agent("recovery", ...)
```

Full healing mode เรียก 4 agents sequentially เพราะแต่ละ stage ต้องการ output จาก stage ก่อนหน้า (RCA result → Impact analysis, RCA error_type → Recovery strategy)

## 16.4 HealthAgent

**Responsibilities:** ดึง pipeline health score จาก `pipeline.pipeline_health`

**Input:** ไม่มี (ดึงข้อมูลล่าสุดเสมอ)

**Output:**
```python
{
    "health_score": 100.0,
    "health_label": "HEALTHY",
    "dq_score": 100.0,
    "drift_score": 100.0,
    "explanation": "<LLM-generated health explanation>",
    "confidence_score": 0.9,
}
```

**RAG Augmentation:** query "pipeline health monitoring" → ดึง documentation เกี่ยวกับ health formula และ thresholds

## 16.5 RCAAgent

**Responsibilities:** วิเคราะห์ root cause ของ incident ล่าสุด

**Input:** `batch_id`, `dag_run_id`, `question`

**Logic:**
1. เรียก `root_cause_engine.analyze()` → structured RCA dict
2. เรียก `bug_investigator._fetch_error_summary()` → error details
3. Augment ด้วย RAG (content_type="incident")
4. ส่งทุกอย่างไป LLM เพื่อ generate human-readable explanation

**Output:**
```python
{
    "root_cause": "...",
    "error_type": "orphan_record",
    "primary_table": "synthea.medications",
    "confidence_score": 0.75,
    "explanation": "<LLM narrative>",
    "suggested_validation": "...",
    "suggested_repair": "...",
}
```

## 16.6 ImpactAgent

**Responsibilities:** BFS traversal ใน knowledge graph เพื่อหา downstream tables ที่ได้รับผลกระทบ

**Input:** `table_name` (primary affected table)

**Logic:**
```python
from spark.knowledge_graph.traversal import get_downstream_impact
impact = get_downstream_impact(table_name, hop_limit=3)
# Returns: list of affected downstream tables
```

**Output:**
```python
{
    "affected_tables": ["marts.condition_summary", "marts.cost_by_condition_age"],
    "impact_summary": "synthea.medications affects 2 downstream marts",
    "confidence_score": 0.8,
}
```

## 16.7 RecoveryAgent

**Responsibilities:** เลือก recovery strategy หรือ execute healing

**Input:** `batch_id`, `dag_run_id`, `error_type`, `execute: bool`

**Two Modes:**
- `execute=False`: แค่ lookup best strategy (read-only)
- `execute=True`: เรียก full `trigger_self_healing()` (สำหรับ autonomous healing)

## 16.8 SQLAgent

**Responsibilities:** Text-to-SQL สำหรับ aggregate mart tables

**Input:** `question` (natural language query)

**Logic:**
1. Keyword routing: detect if question is about patients → use `patient_demographic_summary`
2. Augment schema context ด้วย RAG (content_type="schema")
3. Augment ด้วย Q&A examples (content_type="business")
4. Generate SQL ด้วย LLM
5. Execute SQL บน PostgreSQL
6. Self-correction: ถ้า SQL error → ส่ง error message กลับไป LLM เพื่อ fix

**Table Routing Logic:**
```python
TABLE_KEYWORDS = {
    "patient_demographic_summary": ["patient", "patients", "how many", "count", "กี่คน"],
    "condition_summary": ["condition", "disease", "diagnosis", "โรค"],
    "cost_by_condition_age": ["cost", "expense", "charge", "ค่าใช้จ่าย"],
}
```

Keyword routing แก้ปัญหา embedding ambiguity — `condition_summary` มี "patient" ใน schema ด้วย ทำให้ embedding similarity อาจ route ผิด

## 16.9 CatalogAgent

**Responsibilities:** Search dataset metadata จาก `catalog.*` tables

**Input:** `query` (dataset name หรือ keyword)

**Output:**
```python
{
    "datasets": [...],    # matching datasets
    "glossary": [...],    # relevant business terms
    "columns": [...],     # column metadata with PII flags
}
```

## 16.10 GovernanceAgent

**Responsibilities:** Assess risk level ของ proposed action

**Input:** `action_type`, `context`

**Output:**
```python
{
    "risk_level": "CRITICAL",
    "requires_approval": True,
    "explanation": "Nessie rollback is irreversible...",
}
```

## 16.11 Agent Registry

```python
_AGENT_REGISTRY = {
    "planner": PlannerAgent,
    "health": HealthAgent,
    "rca": RCAAgent,
    "impact": ImpactAgent,
    "recovery": RecoveryAgent,
    "sql": SQLAgent,
    "catalog": CatalogAgent,
    "governance": GovernanceAgent,
}

def get_agent(name: str) -> BaseAgent:
    cls = _AGENT_REGISTRY.get(name)
    if cls is None:
        raise ValueError(f"Unknown agent: {name}")
    return cls()
```

Registry pattern ทำให้ PlannerAgent เรียก sub-agents ด้วย string name และ ง่ายต่อการเพิ่ม agent ใหม่ในอนาคต

---

# บทที่ 17: Hybrid RAG System

## 17.1 RAG Architecture

```
Query Text
    ↓
embed_text(query) → 768-dim vector (via nomic-embed-text)
    ↓
PostgreSQL: SELECT ... FROM pipeline.embeddings
            ORDER BY embedding <=> %s::vector  (cosine distance)
            WHERE content_type = ? (optional filter)
    ↓
Filter: similarity >= 0.60 threshold
    ↓
Top-k documents (k=5 default)
    ↓
Assemble context string
    ↓
Inject into LLM prompt
```

## 17.2 Embedding Pipeline

```python
def embed_text(text: str) -> list[float]:
    # HTTP POST to Ollama nomic-embed-text endpoint
    resp = requests.post(
        f"{OLLAMA_HOST}/api/embeddings",
        json={"model": "nomic-embed-text", "prompt": text},
        timeout=30,
    )
    return resp.json()["embedding"]  # 768-dim float list
```

**Dimension:** 768 → stored as PostgreSQL `vector(768)` type

**Encoding note:** nomic-embed-text ทำ L2 normalization internally ทำให้ cosine similarity = dot product similarity สำหรับ vectors เหล่านี้

## 17.3 Seven Knowledge Sources

### Source 1: documentation (137 chunks)
- **Input:** `.md` files จาก `docs/`, `README.md`, `project_summary.md`
- **Chunking:** แบ่งด้วย 500-char word-boundary chunks
- **Content:** Architecture docs, workflow guides, platform overview

### Source 2: metadata (28 embeddings)
- **Input:** `pipeline.runs` table (last 50 runs)
- **Content:** Per-run stats: batch_id, status, total_rows, quarantined_rows, quarantine_rate
- **Use case:** "What happened in the last pipeline run?"

### Source 3: incident (2 embeddings)
- **Input:** `pipeline.incidents` table (last 200 incidents)
- **Content:** error_type, root_cause, strategy_applied, outcome, evidence summary
- **Use case:** "What were recent failures?" หรือ "Has this error happened before?"

### Source 4: recovery (4 embeddings)
- **Input:** `pipeline.recovery_strategies` table
- **Content:** Strategy name, error_type, risk_level, success_rate, action steps
- **Use case:** "What strategy should I use for orphan records?"

### Source 5: runbook (4 embeddings)
- **Input:** `STRATEGIES` list จาก `strategy_library.py`
- **Content:** Step-by-step operational instructions for each strategy
- **Use case:** "How do I execute NESSIE_ROLLBACK?"

### Source 6: schema (8 embeddings)
- **Input:** `TABLE_SCHEMAS` dict จาก `schema_loader.py`
- **Content:** Table descriptions, column names, data types, business meaning
- **Use case:** SQL generation context

### Source 7: business (21 embeddings)
- **Input:** `EXAMPLES` list จาก `seed_examples.py`
- **Content:** Question-SQL pairs: business questions + their correct SQL queries
- **Use case:** Few-shot examples สำหรับ Text-to-SQL

## 17.4 Retrieval Pipeline

```python
def retrieve_similar(query, content_type=None, top_k=5, threshold=0.60):
    embedding = embed_text(query)
    
    with ReadonlyConnection() as conn:
        # pgvector cosine distance operator: <=>
        if content_type:
            cur.execute("""
                SELECT content_type, content_key, content_text, metadata,
                       1 - (embedding <=> %s::vector) AS similarity
                FROM pipeline.embeddings
                WHERE content_type = %s
                ORDER BY embedding <=> %s::vector
                LIMIT %s
            """, (embedding, content_type, embedding, top_k))
        else:
            # Cross-source retrieval
            cur.execute("""
                SELECT ..., 1 - (embedding <=> %s::vector) AS similarity
                FROM pipeline.embeddings
                ORDER BY embedding <=> %s::vector
                LIMIT %s
            """, (embedding, embedding, top_k))
    
    return [r for r in rows if r["similarity"] >= threshold]
```

**Threshold: 0.60** (ปรับลดจาก 0.70 default)
- nomic-embed-text บน healthcare queries ให้ similarity ~0.60-0.66
- ถ้าใช้ threshold 0.70 จะไม่มี results เลย
- Lesson: **tune threshold ด้วย domain queries จริง ไม่ใช่ generic benchmarks**

## 17.5 Reindexing Pipeline

```bash
python -m spark.rag.reindexer
```

`reindexer.py` เรียก indexer functions ทั้ง 7 ตามลำดับ:
```python
def reindex_all():
    index_documentation()  # 137 chunks
    index_metadata()        # 28 embeddings
    index_incidents()       # 2 embeddings
    index_recovery()        # 4 embeddings
    index_runbooks()        # 4 embeddings
    index_schema()          # 8 embeddings
    index_business()        # 21 embeddings
    # Total: 204 embeddings (+ 2 from incidents = 206)
```

**Upsert Pattern:** `ON CONFLICT (content_type, content_key) DO UPDATE` — ทำให้ reindex ได้บ่อยครั้งโดยไม่ duplicate

## 17.6 Context Assembly

```python
def _augment_with_rag(self, query, content_type=None):
    docs = retrieve_similar(query, content_type=content_type, top_k=3)
    if not docs:
        return ""
    context_parts = [f"[{d['content_type']}] {d['content_text']}" for d in docs]
    return "\n".join(context_parts)
```

Context ถูก prepend ไปยัง LLM prompt:
```
[documentation] The self-healing engine processes...
[metadata] Pipeline run: batch_id=batch_corrupt, status=CRITICAL...
[incident] Incident: error_type=orphan_record, outcome=FAILED...

User Question: What happened in the last batch?
```

---

# บทที่ 18: Knowledge Graph

## 18.1 Graph Architecture

Knowledge Graph ใน platform นี้เป็น **directed graph** (DiGraph) ที่ represent data lineage:
- **Nodes** = entities (jobs, datasets, tables, marts)
- **Edges** = relationships (CONSUMES, PRODUCES, DERIVED_FROM)

## 18.2 Node Types

| node_type | ตัวอย่าง | ความหมาย |
|---|---|---|
| `job` | `job:load_patients` | Airflow/Spark processing job |
| `dataset` | `dataset:self_healing_synthea.patients` | OpenLineage dataset |
| `table` | `table:synthea.patients` | PostgreSQL table |
| `mart` | `mart:patient_summary` | Business mart table |

## 18.3 Edge Types (Relationship Types)

| relationship | ความหมาย |
|---|---|
| `CONSUMES` | Job อ่าน dataset นี้ |
| `PRODUCES` | Job เขียน dataset นี้ |
| `DERIVED_FROM` | Mart ถูก derive จาก table นี้ |

## 18.4 Graph Building Process

**Builder** (`spark/knowledge_graph/builder.py`) ทำงาน 3 ขั้นตอน:

```python
def run_builder(hook):
    # Step 1: Fetch from Marquez REST API
    jobs = _fetch_marquez_jobs()        # GET /api/v1/namespaces/self_healing_synthea/jobs
    datasets = _fetch_marquez_datasets() # GET /api/v1/namespaces/self_healing_synthea/datasets
    
    # Step 2: Build Marquez-derived graph
    nodes, edges = build_graph_from_marquez(jobs, datasets)
    
    # Step 3: Add static topology (tables not tracked by Marquez)
    nodes, edges = _add_static_nodes_and_edges(nodes, edges)
    
    # Step 4: Persist to PostgreSQL
    result = persist_graph(nodes, edges, hook)
```

**Static Topology** เพิ่มเติม relationships ที่ Marquez ไม่ track:
```python
_STATIC_DERIVED_FROM = {
    "mart:patient_summary": ["table:synthea.patients", "table:synthea.encounters"],
    "mart:condition_summary": ["table:synthea.conditions", "table:synthea.patients"],
    "mart:cost_summary": ["table:synthea.encounters", "table:synthea.medications"],
}
```

## 18.5 BFS Impact Traversal

```python
def get_downstream_impact(table_name: str, hop_limit: int = 3) -> list[str]:
    # Load graph from PostgreSQL into NetworkX
    graph = nx.DiGraph()
    for source, target in fetch_edges():
        graph.add_edge(source, target)
    
    start_node = f"table:{table_name}"
    if start_node not in graph:
        return []
    
    descendants = nx.descendants(graph, start_node)
    return list(descendants)
```

**Practical Example:**
```
synthea.medications → orphan_record failure
    ↓ BFS
mart:condition_summary    (DERIVED_FROM medications via encounter join)
mart:cost_by_condition_age (DERIVED_FROM medications via cost fields)
```

→ Impact Agent รายงานว่า 2 mart tables จะมีข้อมูลผิดพลาดถ้า medications มีปัญหา

## 18.6 Knowledge Graph Statistics

จาก validation run จริง:
- **190 job nodes** จาก Marquez lineage
- **29 edges** (ทั้ง Marquez + static topology)
- Refresh ทุก 30 นาทีโดย `02_lineage_builder.py`

## 18.7 Fallback Strategy

ถ้า Marquez ไม่พร้อมใช้:
```python
jobs = _fetch_marquez_jobs()  # → [] (empty, graceful fail)
nodes, edges = build_graph_from_marquez([], [])  # → empty graph
nodes, edges = _add_static_nodes_and_edges(nodes, edges)  # ← static topology เข้ามาแทน
```

Static topology จาก `_STATIC_DERIVED_FROM` และ `Config.RELATIONSHIPS` ยังให้ basic impact analysis ได้ แม้ไม่มี Marquez

---

# บทที่ 19: Text-to-SQL Copilot

## 19.1 Architecture

```
User Question
    ↓
[1] Injection Guard: check 13 patterns → raise ValueError if match
[2] Intent Detection: detect_intent(question) → DATA | PLATFORM | DIAGNOSTIC
[3] Keyword Routing: table selection via TABLE_KEYWORDS
[4] Schema Augmentation: retrieve schema + business examples via RAG
[5] Prompt Building: inject schema + examples + question
[6] LLM: Qwen3.5 9B → generate SQL
[7] SQL Execution: psycopg2 → run on PostgreSQL
[8] Self-Correction: if error → send SQL + error back to LLM for fix
[9] Format Result: return answer + SQL + data
```

## 19.2 Prompt Design

```python
prompt = f"""
You are a SQL expert for a healthcare data platform.
Available tables:
{schema_context}

Example queries:
{rag_examples}

Rules:
- Only use the tables listed above
- Return a single SELECT query only
- Do not use INSERT, UPDATE, DELETE, DROP, or TRUNCATE
- If you cannot answer, say "I cannot generate SQL for this"

Question: {question}

SQL:
```

Temperature=0.1 ทำให้ LLM generate SQL แบบ deterministic ไม่ creative

## 19.3 Safety Controls

### PHI Guardrail
SQL Copilot เข้าถึงเฉพาะ `marts.*` tables:
```python
ALLOWED_TABLES = [
    "marts.patient_demographic_summary",
    "marts.condition_summary", 
    "marts.cost_by_condition_age",
]
```

`synthea.patients`, `synthea.medications` ฯลฯ ไม่อยู่ใน allowed list — individual patient records ไม่ถูกเปิดเผย

### Self-Correction Loop

```python
def _execute_with_retry(sql, conn):
    try:
        result = execute_sql(sql, conn)
        return result, sql
    except Exception as error:
        # Send back to LLM for correction
        fix_prompt = f"The following SQL failed:\n{sql}\nError: {error}\nFix it:"
        fixed_sql = call_llm(fix_prompt)
        return execute_sql(fixed_sql, conn), fixed_sql
```

ลอง fix ครั้งเดียว — ถ้ายัง fail ก็ return error message แทน

## 19.4 Schema Loader

```python
TABLE_SCHEMAS = {
    "patient_demographic_summary": """
        Table: marts.patient_demographic_summary
        Description: Aggregate patient demographics — one row per patient
        Columns: patient_id, age_group (0-20, 21-40, 41-60, 61-80, 80+),
                 gender, total_patients, avg_encounter_count
        NOTE: Use this table for patient count queries.
    """,
    "condition_summary": """...""",
    "cost_by_condition_age": """...""",
}
```

Schema includes disambiguation note (`NOTE: Use this table for patient count queries`) เพื่อช่วย LLM เลือก table ที่ถูกต้อง

---

# บทที่ 20: Enterprise Catalog

## 20.1 Catalog Architecture

Enterprise Metadata Catalog ประกอบด้วย 5 tables ใน `catalog.*` schema:

### catalog.datasets
```sql
CREATE TABLE catalog.datasets (
    dataset_id SERIAL PRIMARY KEY,
    dataset_name TEXT NOT NULL,          -- "synthea.patients"
    schema_name TEXT,                    -- "synthea"
    table_name TEXT,                     -- "patients"
    description TEXT,
    owner TEXT,                          -- "data-engineering"
    data_classification TEXT,           -- "PHI" | "PII" | "PUBLIC"
    sla_freshness_hours INTEGER,        -- 24 (update SLA)
    tags TEXT[],                        -- ["healthcare", "synthea"]
    created_at TIMESTAMPTZ DEFAULT NOW()
);
```

### catalog.columns
```sql
CREATE TABLE catalog.columns (
    column_id SERIAL PRIMARY KEY,
    dataset_id INTEGER REFERENCES catalog.datasets,
    column_name TEXT,
    data_type TEXT,
    description TEXT,
    is_pii BOOLEAN DEFAULT FALSE,       -- PII flag สำหรับ data governance
    is_nullable BOOLEAN DEFAULT TRUE,
    business_term TEXT,                 -- link to glossary
);
```

**PII Column Tracking:** columns ที่ `is_pii=TRUE` จะถูก highlight ใน Streamlit Catalog page และ restricted จาก SQL Copilot

### catalog.glossary
```sql
CREATE TABLE catalog.glossary (
    term_id SERIAL PRIMARY KEY,
    term TEXT UNIQUE,
    domain TEXT,                        -- "healthcare" | "finance" | "operations"
    definition TEXT,
    aliases TEXT[],                     -- ["patient", "member", "beneficiary"]
    steward TEXT,
    created_at TIMESTAMPTZ DEFAULT NOW()
);
```

### catalog.contracts
```sql
CREATE TABLE catalog.contracts (
    contract_id SERIAL PRIMARY KEY,
    dataset_id INTEGER REFERENCES catalog.datasets,
    contract_version TEXT,             -- "v1.0", "v2.0"
    dq_rules JSONB,                    -- [{rule: "required_fields", threshold: 0.99}]
    sla_target_pct NUMERIC,            -- 99.5 (%)
    effective_from DATE,
    effective_to DATE
);
```

Data Contract ระบุ DQ rules ที่ dataset นั้นต้องผ่าน เช่น required_fields ต้องมี completeness ≥ 99.5%

### catalog.schema_registry
```sql
CREATE TABLE catalog.schema_registry (
    registry_id SERIAL PRIMARY KEY,
    dataset_id INTEGER REFERENCES catalog.datasets,
    schema_version TEXT,
    schema_json JSONB,                  -- full column definitions
    schema_hash TEXT,                   -- SHA1 of schema_json
    created_at TIMESTAMPTZ DEFAULT NOW()
);
```

SHA1 hash ทำให้ detect schema drift ได้ — ถ้า hash เปลี่ยน → schema evolved

## 20.2 Seeded Data

Seeder (`spark/catalog/seeder.py`) populate:
- **5 datasets**: patients, conditions, encounters, medications, observations
- **48 columns** (column-level metadata)
- **9 business terms**: Patient, Encounter, Condition, Medication, Observation, Health Score, Quarantine Rate, Data Quality Score, Healing Rate

## 20.3 Catalog Use Cases

1. **Data Discovery:** engineer หา dataset โดย search dataset name หรือ keyword
2. **PII Awareness:** ระบุ columns ที่มีข้อมูลส่วนบุคคล
3. **Lineage Context:** เชื่อม catalog กับ knowledge graph เพื่อดู upstream/downstream
4. **Contract Enforcement:** ตรวจสอบว่า DQ rules ตรงกับ contract requirements

---

# บทที่ 21: Data Warehouse Design

## 21.1 PostgreSQL Schema Design

Platform ใช้ 4 schemas ใน PostgreSQL:

| Schema | Purpose | Tables |
|---|---|---|
| `synthea.*` | Raw warehouse tables | 5 tables |
| `pipeline.*` | Metadata + monitoring + AI | 18 tables |
| `marts.*` | Business aggregate marts | 3 tables |
| `catalog.*` | Enterprise metadata | 5 tables |

## 21.2 Synthea Tables Design

### synthea.patients
```sql
CREATE TABLE synthea.patients (
    id TEXT,
    birthdate DATE,
    deathdate DATE,
    ssn TEXT,
    drivers TEXT,
    passport TEXT,
    prefix TEXT,
    first TEXT,
    last TEXT,
    suffix TEXT,
    maiden TEXT,
    marital TEXT,
    race TEXT,
    ethnicity TEXT,
    gender TEXT,
    birthplace TEXT,
    address TEXT,
    city TEXT,
    state TEXT,
    county TEXT,
    fips TEXT,
    zip TEXT,
    lat NUMERIC,
    lon NUMERIC,
    healthcare_expenses NUMERIC,
    healthcare_coverage NUMERIC,
    income INTEGER,
    batch_id TEXT,                    -- batch tracking
    loaded_at TIMESTAMPTZ DEFAULT NOW()
);
```

`batch_id` column สำคัญมาก — ทำให้ rollback เฉพาะ batch ที่ต้องการได้โดย `DELETE WHERE batch_id = %s`

### synthea.encounters
```sql
CREATE TABLE synthea.encounters (
    id TEXT,
    start_time TIMESTAMPTZ,
    stop_time TIMESTAMPTZ,
    patient_id TEXT,           -- FK → synthea.patients.id
    organization TEXT,
    provider TEXT,
    payer TEXT,
    encounterclass TEXT,
    code TEXT,
    description TEXT,
    base_encounter_cost NUMERIC,
    total_claim_cost NUMERIC,
    payer_coverage NUMERIC,
    reasoncode TEXT,
    reasondescription TEXT,
    batch_id TEXT,
    loaded_at TIMESTAMPTZ DEFAULT NOW()
);
```

## 21.3 Business Mart Design

### marts.patient_demographic_summary
```sql
CREATE TABLE marts.patient_demographic_summary (
    patient_id TEXT,
    age_group TEXT,              -- "0-20", "21-40", "41-60", "61-80", "80+"
    gender TEXT,
    total_patients BIGINT,
    avg_encounter_count NUMERIC
);
```

mart นี้ aggregate จาก `synthea.patients` + `synthea.encounters` — ไม่มี individual patient records

### marts.condition_summary
```sql
CREATE TABLE marts.condition_summary (
    condition_code TEXT,
    condition_description TEXT,
    patient_count BIGINT,
    encounter_count BIGINT,
    prevalence_pct NUMERIC       -- patient_count / total_patients * 100
);
```

### marts.cost_by_condition_age
```sql
CREATE TABLE marts.cost_by_condition_age (
    condition_description TEXT,
    age_group TEXT,
    total_cost NUMERIC,
    avg_cost_per_encounter NUMERIC,
    encounter_count BIGINT
);
```

---

# บทที่ 22: Spark Processing Layer

## 22.1 Spark Architecture

Spark ทำงานใน `spark-iceberg` Docker container โดยใช้ `tabulario/spark-iceberg` image ที่มี:
- Apache Spark 3.5
- Iceberg runtime JARs
- Nessie REST catalog connector
- MinIO/S3 connectors

**SparkSession Configuration:**
```python
spark = (
    SparkSession.builder
    .appName("SelfHealingLakehouse")
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.nessie", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.nessie.catalog-impl", "org.apache.iceberg.nessie.NessieCatalog")
    .config("spark.sql.catalog.nessie.uri", "http://nessie:19120/api/v2")
    .config("spark.sql.catalog.nessie.ref", "main")
    .config("spark.sql.catalog.nessie.warehouse", "s3a://warehouse/")
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .getOrCreate()
)
```

## 22.2 Bronze Layer Writing

```python
def write_bronze(spark, patients_df):
    spark.sql("CREATE NAMESPACE IF NOT EXISTS nessie.bronze")
    
    patients_df.writeTo("nessie.bronze.patients") \
        .tableProperty("write.format.default", "parquet") \
        .createOrReplace()
```

Bronze layer เป็น raw copy จาก PostgreSQL — minimal transformation, เก็บทุก column

## 22.3 Silver Layer Transformation

```python
def write_silver(spark, patients_bronze_df):
    silver_df = patients_bronze_df \
        .filter(col("first").isNotNull()) \
        .filter(col("last").isNotNull()) \
        .filter(col("gender").isin(["M", "F"])) \
        .withColumn("birthdate", to_date(col("birthdate"))) \
        .dropDuplicates(["id"])
    
    silver_df.writeTo("nessie.silver.patients") \
        .using("iceberg") \
        .createOrReplace()
```

Silver layer apply same DQ rules เพื่อ ensure consistency ระหว่าง PostgreSQL DQ และ Iceberg DQ

## 22.4 Gold Layer (Mart Generation)

```python
def write_gold_patient_summary(spark):
    spark.sql("""
        CREATE OR REPLACE TABLE nessie.gold.patient_demographic_summary
        USING iceberg AS
        SELECT 
            p.id as patient_id,
            CASE 
                WHEN DATEDIFF(CURRENT_DATE, p.birthdate)/365 < 21 THEN '0-20'
                WHEN DATEDIFF(CURRENT_DATE, p.birthdate)/365 < 41 THEN '21-40'
                WHEN DATEDIFF(CURRENT_DATE, p.birthdate)/365 < 61 THEN '41-60'
                WHEN DATEDIFF(CURRENT_DATE, p.birthdate)/365 < 81 THEN '61-80'
                ELSE '80+'
            END as age_group,
            p.gender,
            COUNT(DISTINCT p.id) as total_patients,
            AVG(e.encounter_count) as avg_encounter_count
        FROM nessie.silver.patients p
        LEFT JOIN (
            SELECT patient_id, COUNT(*) as encounter_count
            FROM nessie.silver.encounters
            GROUP BY patient_id
        ) e ON p.id = e.patient_id
        GROUP BY p.id, age_group, p.gender
    """)
```

## 22.5 Incremental Processing (MERGE/UPSERT)

สำหรับ production-grade lakehouse ต้องการ incremental processing แทน full replace:

```python
# MERGE INTO นั้น Iceberg รองรับ
spark.sql("""
    MERGE INTO nessie.silver.patients target
    USING new_patients_df source
    ON target.id = source.id
    WHEN MATCHED THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
""")
```

MERGE เป็น atomic operation ใน Iceberg — ถ้า fail จะ rollback ทั้ง operation

