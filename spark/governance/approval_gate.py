"""
Governance approval gate — writes pending approvals to pipeline.ai_suggestions.
The healing orchestrator calls check_and_gate() before executing CRITICAL actions.
DAG sensor polls poll_approved() to unblock.
"""
import json
import os

import psycopg2

_WRITE_DB_CONFIG = {
    "host": os.getenv("POSTGRES_HOST", "localhost"),
    "port": 5432,
    "database": "airflow",
    "user": "airflow",
    "password": "airflow",
}


def _conn():
    return psycopg2.connect(**_WRITE_DB_CONFIG)


def request_approval(action_type: str, context: dict, risk_level: str) -> int:
    """Insert a pending approval row; return the suggestion id."""
    detail = json.dumps({"action_type": action_type, "context": context, "risk_level": risk_level})
    conn = _conn()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO pipeline.ai_suggestions
                    (suggestion_type, question, ai_response, status)
                VALUES ('recovery_action', %s, %s, 'pending')
                RETURNING id
            """, (f"Approval required for {action_type}", detail))
            sid = cur.fetchone()[0]
        conn.commit()
        return sid
    finally:
        conn.close()


def poll_approved(suggestion_id: int) -> bool:
    """Return True if the suggestion has been approved (not pending)."""
    conn = _conn()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT status FROM pipeline.ai_suggestions WHERE id = %s",
                (suggestion_id,),
            )
            row = cur.fetchone()
        return row is not None and row[0] == "approved"
    finally:
        conn.close()


def check_and_gate(action_type: str, context: dict, risk_level: str) -> dict:
    """
    If risk_level == CRITICAL: block execution, write pending approval, return gated=True.
    Otherwise: return gated=False immediately.
    """
    from spark.governance.risk_scorer import requires_approval

    if not requires_approval(risk_level):
        return {"gated": False}

    sid = request_approval(action_type, context, risk_level)
    return {"gated": True, "suggestion_id": sid, "message": f"Action '{action_type}' requires human approval (#{sid})"}
