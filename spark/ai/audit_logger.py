import json
import os
from datetime import datetime, timezone

import psycopg2

from .db_pool import WriteConnection


# Fallback file — ถ้า DB insert fail จะเขียนลงไฟล์นี้แทน
# ป้องกัน audit trail หายไปแบบไม่มีใครรู้
FALLBACK_LOG_PATH = os.path.join(
    os.path.dirname(os.path.dirname(__file__)), "logs", "ai_query_log_fallback.jsonl"
)


def ensure_table_exists() -> None:
    with WriteConnection() as conn:
        with conn.cursor() as cursor:
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS pipeline.ai_query_log (
                    id BIGSERIAL PRIMARY KEY,
                    question TEXT NOT NULL,
                    intent TEXT,
                    generated_sql TEXT,
                    row_count INTEGER,
                    execution_time_ms INTEGER,
                    status TEXT,
                    error_message TEXT,
                    agent_name TEXT DEFAULT NULL,
                    risk_level TEXT DEFAULT NULL,
                    approval_status TEXT DEFAULT NULL,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                )
            """)
            # Migrate existing table if the columns are missing
            cursor.execute("""
                ALTER TABLE pipeline.ai_query_log
                    ADD COLUMN IF NOT EXISTS agent_name TEXT DEFAULT NULL,
                    ADD COLUMN IF NOT EXISTS risk_level TEXT DEFAULT NULL,
                    ADD COLUMN IF NOT EXISTS approval_status TEXT DEFAULT NULL
            """)
        conn.commit()


# ลบ surrogate characters ที่ encode เป็น utf-8 ไม่ได้
# (มักเกิดจาก emoji/unicode ที่ไม่สมบูรณ์ใน LLM output)
def _sanitize(text: str | None) -> str | None:
    if text is None:
        return None

    return text.encode("utf-8", errors="ignore").decode("utf-8")


# เขียน entry ลง fallback file (JSONL) — ใช้เมื่อ DB insert fail
def _write_fallback(entry: dict) -> None:
    try:
        os.makedirs(os.path.dirname(FALLBACK_LOG_PATH), exist_ok=True)

        with open(FALLBACK_LOG_PATH, "a", encoding="utf-8") as f:
            f.write(json.dumps(entry, ensure_ascii=False) + "\n")

    except Exception as fallback_error:
        # ถ้า fallback ก็ fail — print เฉยๆ ไม่ raise (ไม่ทำให้ copilot พัง)
        print(f"[audit_logger] fallback ก็บันทึกไม่ได้: {fallback_error}")


# บันทึก 1 query เข้า audit log
# ไม่ raise exception ออกไป — ถ้า log fail ไม่ควรทำให้ copilot พังตาม
# ใช้ connection pool, sanitize ก่อน insert, fallback เป็นไฟล์ถ้า DB fail
def log_query(
    question: str,
    intent: str,
    generated_sql: str | None,
    row_count: int | None,
    execution_time_ms: int,
    status: str,
    error_message: str | None = None,
    agent_name: str | None = None,
    risk_level: str | None = None,
    approval_status: str | None = None,
) -> None:
    entry = {
        "question": _sanitize(question),
        "intent": _sanitize(intent),
        "generated_sql": _sanitize(generated_sql),
        "row_count": row_count,
        "execution_time_ms": execution_time_ms,
        "status": _sanitize(status),
        "error_message": _sanitize(error_message),
        "agent_name": _sanitize(agent_name),
        "risk_level": _sanitize(risk_level),
        "approval_status": _sanitize(approval_status),
        "created_at": datetime.now(timezone.utc).isoformat(),
    }

    try:
        with WriteConnection() as conn:
            with conn.cursor() as cursor:
                cursor.execute("""
                    INSERT INTO pipeline.ai_query_log
                        (question, intent, generated_sql, row_count,
                         execution_time_ms, status, error_message,
                         agent_name, risk_level, approval_status)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                """, (
                    entry["question"], entry["intent"], entry["generated_sql"],
                    entry["row_count"], entry["execution_time_ms"],
                    entry["status"], entry["error_message"],
                    entry["agent_name"], entry["risk_level"], entry["approval_status"],
                ))
            conn.commit()

    except Exception as error:
        print(f"[audit_logger] DB insert ไม่สำเร็จ: {error} — บันทึกลง fallback file แทน")
        _write_fallback(entry)