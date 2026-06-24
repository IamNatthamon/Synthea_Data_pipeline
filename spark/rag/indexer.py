"""
Seven indexing functions — one per RAG content type.
All writes use WriteConnection. All embedding via embed_text().
Each function upserts: ON CONFLICT (content_type, content_key) DO UPDATE.
"""
import json
import logging
import os
from pathlib import Path

import psycopg2.extras

from spark.ai.db_pool import WriteConnection
from spark.rag.embedder import embed_text

logger = logging.getLogger(__name__)

_AIRFLOW_HOME = os.getenv("AIRFLOW_HOME", "/opt/airflow")
_DOCS_DIR = Path(_AIRFLOW_HOME) / "docs"
_PROJECT_DIR = Path(_AIRFLOW_HOME)
# Fallback: project root when AIRFLOW_HOME is not set (local dev outside Docker)
_PROJECT_ROOT = Path(__file__).parent.parent.parent

_CHUNK_SIZE = 500


def _upsert_embedding(conn, content_type: str, content_key: str, content_text: str, metadata: dict) -> None:
    vec = embed_text(content_text)
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO pipeline.embeddings
                (content_type, content_key, content_text, embedding, metadata)
            VALUES (%s, %s, %s, %s::vector, %s::jsonb)
            ON CONFLICT (content_type, content_key)
            DO UPDATE SET
                content_text = EXCLUDED.content_text,
                embedding    = EXCLUDED.embedding,
                metadata     = EXCLUDED.metadata,
                created_at   = NOW()
            """,
            (content_type, content_key, content_text, vec, json.dumps(metadata)),
        )
    conn.commit()


def _chunk_text(text: str, chunk_size: int = _CHUNK_SIZE) -> list[str]:
    words = text.split()
    chunks, current = [], []
    length = 0
    for word in words:
        current.append(word)
        length += len(word) + 1
        if length >= chunk_size:
            chunks.append(" ".join(current))
            current, length = [], 0
    if current:
        chunks.append(" ".join(current))
    return chunks


def index_documentation() -> int:
    """Embed all .md files from the docs/ directory."""
    count = 0
    docs_paths = list(_DOCS_DIR.glob("**/*.md")) if _DOCS_DIR.exists() else []

    # Fallback: also scan project root docs/ and summaries when running locally
    for fallback_dir in [_PROJECT_ROOT / "docs", _PROJECT_ROOT]:
        if fallback_dir.exists() and fallback_dir != _DOCS_DIR and fallback_dir != _PROJECT_DIR:
            for p in fallback_dir.glob("*.md"):
                if p not in docs_paths:
                    docs_paths.append(p)

    # Also try project root README/summary
    for extra in [
        _PROJECT_DIR / "README.md", _PROJECT_DIR / "project_summary.md",
        _PROJECT_ROOT / "README.md", _PROJECT_ROOT / "project_summary.md",
    ]:
        if extra.exists() and extra not in docs_paths:
            docs_paths.append(extra)

    with WriteConnection() as conn:
        for doc_path in docs_paths:
            text = doc_path.read_text(encoding="utf-8", errors="ignore")
            chunks = _chunk_text(text)
            rel = doc_path.name
            for i, chunk in enumerate(chunks):
                key = f"{rel}:{i}"
                _upsert_embedding(conn, "documentation", key, chunk, {"file": rel, "chunk": i})
                count += 1

    logger.info(f"Indexed {count} documentation chunks")
    return count


def index_metadata() -> int:
    """Embed recent pipeline.runs rows as serialized text."""
    from spark.ai.db_pool import ReadonlyConnection
    import psycopg2.extras

    with ReadonlyConnection() as rconn:
        with rconn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
            cur.execute("""
                SELECT dag_run_id, batch_id, status, total_rows, quarantined_rows,
                       quarantine_rate, success_rate, created_at
                FROM pipeline.runs
                ORDER BY created_at DESC
                LIMIT 50
            """)
            rows = [dict(r) for r in cur.fetchall()]

    count = 0
    with WriteConnection() as wconn:
        for row in rows:
            text = (
                f"Pipeline run: batch_id={row['batch_id']}, status={row['status']}, "
                f"total_rows={row['total_rows']}, quarantined={row['quarantined_rows']}, "
                f"quarantine_rate={row['quarantine_rate']}, success_rate={row['success_rate']}, "
                f"run_at={row['created_at']}"
            )
            _upsert_embedding(wconn, "metadata", row["dag_run_id"], text, {"batch_id": row["batch_id"], "status": row["status"]})
            count += 1

    logger.info(f"Indexed {count} metadata rows")
    return count


def index_incidents() -> int:
    """Embed pipeline.incidents rows (root_cause + evidence)."""
    from spark.ai.db_pool import ReadonlyConnection
    import psycopg2.extras

    with ReadonlyConnection() as rconn:
        with rconn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
            cur.execute("""
                SELECT incident_id::text, error_type, severity, root_cause, evidence,
                       strategy_applied, outcome, verification_result, created_at
                FROM pipeline.incidents
                ORDER BY created_at DESC
                LIMIT 200
            """)
            rows = [dict(r) for r in cur.fetchall()]

    count = 0
    with WriteConnection() as wconn:
        for row in rows:
            evidence_text = json.dumps(row["evidence"] or {})[:300]
            text = (
                f"Incident: error_type={row['error_type']}, severity={row['severity']}, "
                f"root_cause={row['root_cause']}, strategy={row['strategy_applied']}, "
                f"outcome={row['outcome']}, verification={row['verification_result']}. "
                f"Evidence: {evidence_text}"
            )
            _upsert_embedding(wconn, "incident", row["incident_id"], text, {
                "error_type": row["error_type"],
                "outcome": row["outcome"],
            })
            count += 1

    logger.info(f"Indexed {count} incident rows")
    return count


def index_recovery() -> int:
    """Embed pipeline.recovery_strategies rows."""
    from spark.ai.db_pool import ReadonlyConnection
    import psycopg2.extras

    with ReadonlyConnection() as rconn:
        with rconn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
            cur.execute("""
                SELECT strategy_name, error_type, action_steps, success_rate,
                       confidence_score, risk_level, attempt_count
                FROM pipeline.recovery_strategies
            """)
            rows = [dict(r) for r in cur.fetchall()]

    count = 0
    with WriteConnection() as wconn:
        for row in rows:
            steps = json.dumps(row["action_steps"] or [])[:400]
            text = (
                f"Recovery strategy: {row['strategy_name']} for error_type={row['error_type']}, "
                f"risk_level={row['risk_level']}, success_rate={row['success_rate']}, "
                f"confidence={row['confidence_score']}, attempts={row['attempt_count']}. "
                f"Steps: {steps}"
            )
            _upsert_embedding(wconn, "recovery", row["strategy_name"], text, {
                "error_type": row["error_type"],
                "risk_level": row["risk_level"],
                "success_rate": float(row["success_rate"]),
            })
            count += 1

    logger.info(f"Indexed {count} recovery strategies")
    return count


def index_runbooks() -> int:
    """Embed strategy descriptions as operational runbooks."""
    from spark.healing.strategy_library import STRATEGIES

    count = 0
    with WriteConnection() as wconn:
        for s in STRATEGIES:
            steps_text = "; ".join(
                f"step {step['step']}: {step['action']} (params: {json.dumps(step.get('params', {}))})"
                for step in s["action_steps"]
            )
            text = (
                f"Runbook for {s['strategy_name']}: handles error_type={s['error_type']}, "
                f"risk={s['risk_level']}, baseline_success_rate={s['success_rate']}. "
                f"Steps: {steps_text}"
            )
            _upsert_embedding(wconn, "runbook", s["strategy_name"] + "_runbook", text, {
                "strategy_name": s["strategy_name"],
                "error_type": s["error_type"],
            })
            count += 1

    logger.info(f"Indexed {count} runbooks")
    return count


def index_schema() -> int:
    """Embed TABLE_SCHEMAS from schema_loader as schema documentation."""
    from spark.ai.schema_loader import TABLE_SCHEMAS

    count = 0
    with WriteConnection() as wconn:
        for table_name, schema_text in TABLE_SCHEMAS.items():
            _upsert_embedding(wconn, "schema", table_name, schema_text, {"table": table_name})
            count += 1

    logger.info(f"Indexed {count} schema entries")
    return count


def index_business() -> int:
    """Embed Q&A examples from seed_examples as business knowledge."""
    from spark.seed_examples import EXAMPLES

    count = 0
    with WriteConnection() as wconn:
        for ex in EXAMPLES:
            q = ex.get("question", "")
            sql = ex.get("sql", ex.get("sql_query", ""))
            text = f"Business question: {q}\nSQL answer: {sql}"
            key = q[:60].replace(" ", "_").replace("?", "")
            _upsert_embedding(wconn, "business", key, text, {"question": q})
            count += 1

    logger.info(f"Indexed {count} business Q&A examples")
    return count
