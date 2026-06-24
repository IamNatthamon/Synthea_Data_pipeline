import psycopg2.extras

from .db_pool import ReadonlyConnection
from .qwen_client import call_qwen_safe


# หา DQ rules ที่ fail บ่อยที่สุด (จาก spark_quality)
def _fetch_recurring_failures(limit: int = 10) -> list[dict]:
    with ReadonlyConnection() as conn:
        with conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cursor:
            cursor.execute("""
                SELECT
                    table_name, rule_type, column_name,
                    COUNT(*) AS failure_count,
                    AVG(failed_rows) AS avg_failed_rows,
                    MAX(failed_rows) AS max_failed_rows
                FROM pipeline.spark_quality
                WHERE passed = false
                GROUP BY table_name, rule_type, column_name
                ORDER BY failure_count DESC
                LIMIT %s
            """, (limit,))

            return [dict(row) for row in cursor.fetchall()]


# หา error_type ที่พบบ่อยใน quarantine (Phase 1)
def _fetch_recurring_quarantine(limit: int = 10) -> list[dict]:
    with ReadonlyConnection() as conn:
        with conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cursor:
            cursor.execute("""
                SELECT
                    table_name, error_type,
                    COUNT(*) AS occurrence_count,
                    COUNT(DISTINCT dag_run_id) AS batch_count
                FROM pipeline.quarantine
                GROUP BY table_name, error_type
                ORDER BY occurrence_count DESC
                LIMIT %s
            """, (limit,))

            return [dict(row) for row in cursor.fetchall()]


def _build_prompt(question: str, dq_failures: list[dict], quarantine_patterns: list[dict]) -> str:
    lines = ["=== Recurring DQ Failures (Phase 3.4 Spark) ==="]

    if not dq_failures:
        lines.append("ไม่มี recurring DQ failures")
    else:
        for item in dq_failures:
            lines.append(
                f"table={item['table_name']} "
                f"rule={item['rule_type']} "
                f"column={item['column_name']} "
                f"fail_count={item['failure_count']} "
                f"avg_failed_rows={item['avg_failed_rows']:.1f} "
                f"max_failed_rows={item['max_failed_rows']}"
            )

    lines.append("\n=== Recurring Quarantine Patterns (Phase 1) ===")

    if not quarantine_patterns:
        lines.append("ไม่มี recurring quarantine patterns")
    else:
        for item in quarantine_patterns:
            lines.append(
                f"table={item['table_name']} "
                f"error_type={item['error_type']} "
                f"occurrences={item['occurrence_count']} "
                f"in {item['batch_count']} batches"
            )

    summary_text = "\n".join(lines)

    return f"""
คุณคือ AI Validation Assistant สำหรับ Self-Healing Synthea Pipeline

หน้าที่ของคุณคือ
1. วิเคราะห์ pattern ของ DQ failures และ quarantine records ที่เกิดซ้ำ
2. เสนอ validation rule ใหม่ที่ควรเพิ่ม เพื่อจับปัญหาตั้งแต่ Phase 1
3. เสนอ repair logic ที่เหมาะสม

ตอบเป็นภาษาไทย กระชับ ชัดเจน
ถ้าไม่มี pattern ที่น่าสนใจ ให้บอกว่า pipeline ทำงานดีอยู่แล้ว

{summary_text}

=== คำถาม ===
{question}

=== โครงสร้างคำตอบ (ถ้ามี pattern ที่ควรแก้) ===
1. Pattern ที่พบ: (อธิบาย pattern)
2. Suggested Validation Rule: (rule ที่ควรเพิ่มใน Phase 1)
3. Suggested Repair Logic: (วิธี repair ที่เหมาะสม)
""".strip()


# วิเคราะห์ pattern แล้วเสนอ validation rule ใหม่
def suggest_validation(question: str) -> str:
    dq_failures = _fetch_recurring_failures()
    quarantine_patterns = _fetch_recurring_quarantine()

    prompt = _build_prompt(question, dq_failures, quarantine_patterns)

    return call_qwen_safe(prompt)