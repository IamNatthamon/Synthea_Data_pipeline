import os
import json
from datetime import datetime

import psycopg2
import psycopg2.extras

from .validation_assistant import suggest_validation


# ใช้ connection แยกสำหรับ insert (ai_readonly insert ไม่ได้)
# ต้องใช้ user ที่มีสิทธิ์เขียนใน pipeline schema
WRITE_DB_CONFIG = {
    "host": os.getenv("POSTGRES_HOST", "localhost"),
    "port": 5432,
    "database": "airflow",
    "user": "airflow",
    "password": "airflow",
}


# สร้าง table สำหรับเก็บ AI suggestions + human decisions (ถ้ายังไม่มี)
def ensure_table_exists() -> None:
    conn = psycopg2.connect(**WRITE_DB_CONFIG)

    try:
        with conn.cursor() as cursor:
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS pipeline.ai_suggestions (
                    id BIGSERIAL PRIMARY KEY,
                    suggestion_type TEXT NOT NULL,
                    question TEXT,
                    ai_response TEXT NOT NULL,
                    status TEXT NOT NULL DEFAULT 'pending',
                    reviewed_by TEXT,
                    reviewed_at TIMESTAMPTZ,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                )
            """)
        conn.commit()
    finally:
        conn.close()


# บันทึก AI suggestion ใหม่ → status = pending
def _save_suggestion(suggestion_type: str, question: str, ai_response: str) -> int:
    conn = psycopg2.connect(**WRITE_DB_CONFIG)

    try:
        with conn.cursor() as cursor:
            cursor.execute("""
                INSERT INTO pipeline.ai_suggestions
                    (suggestion_type, question, ai_response, status)
                VALUES (%s, %s, %s, 'pending')
                RETURNING id
            """, (suggestion_type, question, ai_response))

            suggestion_id = cursor.fetchone()[0]

        conn.commit()
        return suggestion_id
    finally:
        conn.close()


# Step 1 — AI เสนอ (เรียก Validation Assistant แล้วบันทึกเป็น pending)
def propose_validation_rule(question: str) -> dict:
    ensure_table_exists()

    ai_response = suggest_validation(question)
    suggestion_id = _save_suggestion(
        suggestion_type="validation_rule",
        question=question,
        ai_response=ai_response,
    )

    return {
        "suggestion_id": suggestion_id,
        "ai_response": ai_response,
        "status": "pending",
    }


# Step 2 — ดู suggestions ที่รอ approve
def list_pending_suggestions() -> list[dict]:
    conn = psycopg2.connect(**WRITE_DB_CONFIG)

    try:
        with conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cursor:
            cursor.execute("""
                SELECT id, suggestion_type, question, ai_response, created_at
                FROM pipeline.ai_suggestions
                WHERE status = 'pending'
                ORDER BY created_at DESC
            """)
            return [dict(row) for row in cursor.fetchall()]
    finally:
        conn.close()


# Step 3 — Human Approve / Reject
def review_suggestion(suggestion_id: int, decision: str, reviewed_by: str = "user") -> dict:
    if decision not in ("approved", "rejected"):
        raise ValueError("decision ต้องเป็น 'approved' หรือ 'rejected'")

    conn = psycopg2.connect(**WRITE_DB_CONFIG)

    try:
        with conn.cursor() as cursor:
            cursor.execute("""
                UPDATE pipeline.ai_suggestions
                SET status = %s, reviewed_by = %s, reviewed_at = %s
                WHERE id = %s AND status = 'pending'
                RETURNING id
            """, (decision, reviewed_by, datetime.utcnow(), suggestion_id))

            result = cursor.fetchone()

        conn.commit()

        if result is None:
            return {"status": "error", "message": "ไม่พบ suggestion ที่ pending"}

        return {
            "suggestion_id": suggestion_id,
            "status": decision,
            "message": (
                f"บันทึกการตัดสินใจ: {decision}. "
                "หากต้องการนำไปใช้จริง ให้ engineer นำ Suggested Validation Rule "
                "ไป implement ใน Phase 1 self_healing_synthea_basic DAG"
            ) if decision == "approved" else "ปฏิเสธ suggestion นี้แล้ว",
        }
    finally:
        conn.close()


def run_cli() -> None:
    ensure_table_exists()

    print("\n=== Human-in-the-Loop Repair ===")
    print("1. สร้าง suggestion ใหม่")
    print("2. ดู pending suggestions")
    print("3. Approve/Reject suggestion")
    print("4. exit\n")

    while True:
        choice = input("เลือก (1-4): ").strip()

        if choice == "1":
            question = input("คำถามสำหรับ AI Validation Assistant: ").strip()
            print("\nAI กำลังวิเคราะห์...")
            result = propose_validation_rule(question)
            print(f"\n[Suggestion #{result['suggestion_id']}]")
            print(result["ai_response"])
            print()

        elif choice == "2":
            suggestions = list_pending_suggestions()
            if not suggestions:
                print("\nไม่มี pending suggestions\n")
                continue
            for s in suggestions:
                print(f"\n[#{s['id']}] {s['question']}")
                print(f"  {s['ai_response'][:200]}...")
            print()

        elif choice == "3":
            suggestion_id = int(input("Suggestion ID: ").strip())
            decision = input("approve หรือ reject: ").strip().lower()
            decision = "approved" if decision == "approve" else "rejected"
            result = review_suggestion(suggestion_id, decision)
            print(f"\n{result['message']}\n")

        elif choice == "4":
            break

        else:
            print("เลือก 1-4 เท่านั้น\n")


if __name__ == "__main__":
    run_cli()