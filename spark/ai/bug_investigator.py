import psycopg2.extras

from .db_pool import ReadonlyConnection
from .qwen_client import call_qwen_safe


# สรุปจำนวน error แยกตาม error_type + table_name
def _fetch_error_summary(dag_run_id: str | None = None) -> list[dict]:
    with ReadonlyConnection() as conn:
        with conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cursor:
            if dag_run_id:
                cursor.execute("""
                    SELECT
                        table_name, error_type, severity,
                        COUNT(*) AS error_count
                    FROM pipeline.quarantine
                    WHERE dag_run_id = %s
                    GROUP BY table_name, error_type, severity
                    ORDER BY error_count DESC
                """, (dag_run_id,))
            else:
                cursor.execute("""
                    SELECT
                        table_name, error_type, severity,
                        COUNT(*) AS error_count
                    FROM pipeline.quarantine
                    GROUP BY table_name, error_type, severity
                    ORDER BY error_count DESC
                    LIMIT 20
                """)

            return [dict(row) for row in cursor.fetchall()]


# ดึงตัวอย่าง record ที่มีปัญหา สำหรับ error_type ที่ระบุ
def _fetch_sample_records(error_type: str, table_name: str, limit: int = 3) -> list[dict]:
    with ReadonlyConnection() as conn:
        with conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cursor:
            cursor.execute("""
                SELECT record_key, issue_detail, raw_record
                FROM pipeline.quarantine
                WHERE error_type = %s AND table_name = %s
                ORDER BY created_at DESC
                LIMIT %s
            """, (error_type, table_name, limit))

            return [dict(row) for row in cursor.fetchall()]


def _build_prompt(question: str, error_summary: list[dict], samples: dict) -> str:
    lines = ["=== Error Summary (table x error_type) ==="]

    for item in error_summary:
        lines.append(
            f"table={item['table_name']} "
            f"error_type={item['error_type']} "
            f"severity={item['severity']} "
            f"count={item['error_count']}"
        )

    lines.append("\n=== Sample Records ===")
    for key, records in samples.items():
        lines.append(f"\n[{key}]")
        for record in records:
            lines.append(
                f"  record_key={record['record_key']} "
                f"issue={record['issue_detail']}"
            )

    summary_text = "\n".join(lines)

    return f"""
คุณคือ AI Bug Investigator สำหรับ Self-Healing Synthea Pipeline

วิเคราะห์ error patterns จากข้อมูล quarantine
หา Root Cause และเสนอ Suggested Fix
ตอบเป็นภาษาไทย กระชับ ชัดเจน

{summary_text}

=== คำถาม ===
{question}

=== โครงสร้างคำตอบ ===
1. Root Cause: (สาเหตุที่เป็นไปได้)
2. Affected Tables: (table ที่ได้รับผลกระทบ)
3. Suggested Fix: (วิธีแก้ที่เสนอ)
""".strip()


# วิเคราะห์ root cause จาก quarantine data
def investigate(question: str, dag_run_id: str | None = None) -> str:
    error_summary = _fetch_error_summary(dag_run_id)

    if not error_summary:
        return "ไม่พบ error ใน quarantine — pipeline ทำงานปกติ"

    # ดึง sample สำหรับ error_type ที่พบมากที่สุด (top 3)
    samples = {}
    for item in error_summary[:3]:
        key = f"{item['table_name']}.{item['error_type']}"
        samples[key] = _fetch_sample_records(
            error_type=item["error_type"],
            table_name=item["table_name"],
        )

    prompt = _build_prompt(question, error_summary, samples)

    # Phase 10: augment prompt with similar past incidents from RAG
    try:
        from spark.rag.retriever import retrieve_similar
        similar = retrieve_similar(question, content_type="incident", top_k=3)
        if similar:
            rag_lines = ["\n=== Similar Past Incidents (from memory) ==="]
            for s in similar:
                rag_lines.append(f"[similarity={s['similarity']:.2f}] {s['content_text'][:200]}")
            prompt = prompt + "\n" + "\n".join(rag_lines)
    except Exception:
        pass  # RAG is optional — never block the investigator

    return call_qwen_safe(prompt)