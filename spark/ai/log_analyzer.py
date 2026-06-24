import psycopg2.extras

from .db_pool import ReadonlyConnection
from .qwen_client import call_qwen_safe


# ดึง batch runs ล่าสุด พร้อม per-table quality
def _fetch_recent_runs(limit: int = 5) -> list[dict]:
    with ReadonlyConnection() as conn:
        with conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cursor:
            cursor.execute("""
                SELECT
                    batch_id, dag_id, dag_run_id, status,
                    total_tables, total_rows, success_rows,
                    healed_rows, quarantined_rows,
                    success_rate, healing_rate, quarantine_rate,
                    created_at
                FROM pipeline.runs
                ORDER BY created_at DESC
                LIMIT %s
            """, (limit,))

            return [dict(row) for row in cursor.fetchall()]


# ดึง per-table quality ของ batch ที่ระบุ
def _fetch_table_quality(dag_run_id: str) -> list[dict]:
    with ReadonlyConnection() as conn:
        with conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cursor:
            cursor.execute("""
                SELECT
                    table_name, status,
                    total_rows, success_rows, healed_rows, quarantined_rows,
                    success_rate, healing_rate, quarantine_rate
                FROM pipeline.quality
                WHERE dag_run_id = %s
                ORDER BY table_name
            """, (dag_run_id,))

            return [dict(row) for row in cursor.fetchall()]


# หา batch ที่มีปัญหา (CRITICAL หรือ WARNING)
def find_problem_batches(limit: int = 5) -> list[dict]:
    runs = _fetch_recent_runs(limit)
    return [run for run in runs if run["status"] != "HEALTHY"]


def _build_log_analysis_prompt(runs: list[dict], table_details: dict) -> str:
    lines = ["=== Recent Batch Runs ==="]

    for run in runs:
        lines.append(
            f"batch_id={run['batch_id']} "
            f"status={run['status']} "
            f"total_rows={run['total_rows']} "
            f"quarantined={run['quarantined_rows']} "
            f"quarantine_rate={run['quarantine_rate']} "
            f"created_at={run['created_at']}"
        )

        details = table_details.get(run["dag_run_id"], [])
        for table in details:
            if table["status"] != "HEALTHY":
                lines.append(
                    f"  - table={table['table_name']} "
                    f"status={table['status']} "
                    f"quarantined={table['quarantined_rows']}/{table['total_rows']} "
                    f"quarantine_rate={table['quarantine_rate']}"
                )

    return "\n".join(lines)


def _build_prompt(question: str, runs: list[dict], table_details: dict) -> str:
    log_data = _build_log_analysis_prompt(runs, table_details)

    return f"""
คุณคือ AI Log Analyzer สำหรับ Self-Healing Synthea Pipeline

วิเคราะห์ batch runs ล่าสุด แล้วตอบคำถาม
ตอบเป็นภาษาไทย กระชับ ชัดเจน
ถ้า batch ไหน status ไม่ใช่ HEALTHY ให้บอก table ที่มีปัญหาและ quarantine rate

{log_data}

=== คำถาม ===
{question}
""".strip()


# วิเคราะห์ batch runs แล้วตอบคำถามภาษาธรรมชาติ
def analyze_logs(question: str, limit: int = 5) -> str:
    runs = _fetch_recent_runs(limit)

    if not runs:
        return "ไม่พบข้อมูล batch run"

    table_details = {
        run["dag_run_id"]: _fetch_table_quality(run["dag_run_id"])
        for run in runs
    }

    prompt = _build_prompt(question, runs, table_details)

    return call_qwen_safe(prompt)