import time

from .intent_detector import detect_intent, detect_diagnostic_type
from .sql_generator import generate_sql, regenerate_sql_with_error, SQLGenerationError
from .sql_executor import execute_sql, SQLExecutionError
from .answer_formatter import format_answer
from .platform_copilot import ask as ask_platform
from .context_builder import build_context
from .log_analyzer import analyze_logs
from .bug_investigator import investigate
from .validation_assistant import suggest_validation
from .audit_logger import ensure_table_exists, log_query


def load_context() -> str:
    """Build LLM-ready platform context from PostgreSQL — no Spark required."""
    return build_context()


# Mode 2 — Text-to-SQL (with V3 Self-Correction — retry สูงสุด 1 ครั้งถ้า error/ผลว่าง)
def _handle_data_question(question: str) -> tuple[str, dict]:
    audit = {"generated_sql": None, "row_count": None, "status": "success", "error_message": None}

    try:
        sql = generate_sql(question)
    except SQLGenerationError as error:
        audit["status"] = "no_sql"
        audit["error_message"] = str(error)
        return str(error), audit

    audit["generated_sql"] = sql
    print(f"\n[SQL] {sql}\n")

    retry_reason = None

    try:
        columns, rows, has_where = execute_sql(sql)

        # #3 — ผลลัพธ์ว่างและมี WHERE clause → อาจเป็น semantic mismatch
        # (เช่น WHERE gender = 'Male' แต่ค่าจริงเป็น 'male')
        if not rows and has_where:
            retry_reason = (
                "Query รันสำเร็จแต่ไม่พบข้อมูล (0 แถว) ทั้งที่ table นี้มีข้อมูลอยู่ "
                "เป็นไปได้ว่า WHERE clause filter ผิด (เช่น ค่าใน column ไม่ตรงกับที่เขียนไว้ "
                "อาจเป็นเรื่อง case-sensitivity หรือ value ที่ไม่ถูกต้อง) "
                "ลองเขียน SQL ใหม่โดยไม่ใช้ WHERE หรือใช้เงื่อนไขที่ถูกต้องกว่า"
            )

    except SQLExecutionError as first_error:
        retry_reason = str(first_error)

    # ไม่ต้อง retry — สำเร็จและมีข้อมูล (หรือว่างแต่ไม่มี WHERE — ถือว่าถูกต้องแล้ว)
    if retry_reason is None:
        audit["row_count"] = len(rows)
        return format_answer(question, sql, columns, rows), audit

    # V3 Self-Correction — ส่ง error/เหตุผลกลับให้ Qwen แก้ ลองอีก 1 ครั้ง
    print(f"[Retry] {retry_reason} — กำลังให้ AI แก้ไข...")

    try:
        fixed_sql = regenerate_sql_with_error(question, sql, retry_reason)
    except SQLGenerationError as gen_error:
        # ถ้า retry คืน NO_SQL (เช่น governance: ถามระดับบุคคล)
        # ใช้ message จาก gen_error เพราะอธิบายเหตุผลชัดเจนกว่า
        audit["status"] = "no_sql_after_retry"
        audit["error_message"] = str(gen_error)
        return str(gen_error), audit

    # #1 — ถ้า Qwen ตอบ SQL เดิมเป๊ะ (ไม่ได้แก้จริง) → ไม่ execute ซ้ำ ยอมแพ้เลย
    # ป้องกัน double-latency โดยไม่ได้ผลลัพธ์ใหม่
    if fixed_sql.strip() == sql.strip():
        audit["status"] = "execution_error" if "Database error" in retry_reason or "ไม่ผ่านการตรวจสอบ" in retry_reason else "empty_result"
        audit["error_message"] = f"AI แก้ SQL เหมือนเดิม ไม่ retry ซ้ำ: {retry_reason}"
        return (
            "ไม่สามารถหาข้อมูลที่ตรงกับคำถามนี้ได้ "
            "ลองถามด้วยคำที่กว้างขึ้นหรือเปลี่ยนมุมคำถามดูครับ"
        ), audit

    audit["generated_sql"] = fixed_sql
    print(f"\n[SQL retry] {fixed_sql}\n")

    try:
        columns, rows, _ = execute_sql(fixed_sql)
        sql = fixed_sql
        audit["status"] = "success_after_retry"
    except SQLExecutionError as second_error:
        audit["status"] = "execution_error"
        audit["error_message"] = f"{retry_reason} | retry: {second_error}"
        return f"ไม่สามารถ query ได้ (ลองแก้แล้ว): {second_error}", audit

    audit["row_count"] = len(rows)

    if not rows:
        return "ไม่พบข้อมูลที่ตรงกับคำถาม", audit

    return format_answer(question, sql, columns, rows), audit


# Mode 1 — Platform Q&A (health score, drift)
def _handle_platform_question(question: str, context: str) -> tuple[str, dict]:
    audit = {"generated_sql": None, "row_count": None, "status": "success", "error_message": None}

    try:
        answer = ask_platform(question, context)
    except Exception as error:
        audit["status"] = "error"
        audit["error_message"] = str(error)
        return f"เกิดข้อผิดพลาด: {error}", audit

    return answer, audit


# Diagnostic — Log Analyzer / Bug Investigator / Validation Assistant
def _handle_diagnostic_question(question: str) -> tuple[str, dict]:
    audit = {"generated_sql": None, "row_count": None, "status": "success", "error_message": None}

    diagnostic_type = detect_diagnostic_type(question)
    print(f"[Diagnostic] {diagnostic_type}")

    try:
        if diagnostic_type == "log":
            answer = analyze_logs(question)
        elif diagnostic_type == "bug":
            answer = investigate(question)
        else:
            answer = suggest_validation(question)
    except Exception as error:
        audit["status"] = "error"
        audit["error_message"] = str(error)
        return f"เกิดข้อผิดพลาด: {error}", audit

    audit["status"] = f"success:{diagnostic_type}"

    return answer, audit


# Entry point — รวมทั้ง 3 modes ผ่าน intent detection + audit logging
# Phase 9: use_agents=True routes through multi-agent PlannerAgent instead of direct handlers
def ask(question: str, platform_context: str, use_agents: bool = False) -> str:
    start_time = time.perf_counter()

    if use_agents:
        try:
            from spark.agents.planner_agent import PlannerAgent
            from spark.agents.models import AgentTask
            planner = PlannerAgent()
            result = planner.run(AgentTask(
                task_type="EXPLAIN",
                inputs={"question": question, "context": platform_context},
            ))
            answer = result.outputs.get("answer") or str(result.outputs)
            intent = result.outputs.get("intent", "PLATFORM").lower()
            audit = {"generated_sql": result.outputs.get("sub_result", {}).get("sql"), "row_count": None, "status": result.status, "error_message": result.error_message}
            elapsed_ms = int((time.perf_counter() - start_time) * 1000)
            log_query(question=question, intent=intent, generated_sql=audit["generated_sql"], row_count=audit["row_count"], execution_time_ms=elapsed_ms, status=audit["status"], error_message=audit["error_message"])
            return answer
        except Exception:
            pass  # fall through to standard path on agent failure

    intent = detect_intent(question)
    print(f"[Intent] {intent}")

    if intent == "diagnostic":
        answer, audit = _handle_diagnostic_question(question)
    elif intent == "data":
        answer, audit = _handle_data_question(question)
    else:
        answer, audit = _handle_platform_question(question, platform_context)

    elapsed_ms = int((time.perf_counter() - start_time) * 1000)

    log_query(
        question=question,
        intent=intent,
        generated_sql=audit["generated_sql"],
        row_count=audit["row_count"],
        execution_time_ms=elapsed_ms,
        status=audit["status"],
        error_message=audit["error_message"],
    )

    return answer


def run_cli() -> None:
    print("\n=== AI Copilot (Phase 7) ===")
    print("Mode 1: Platform Q&A   — health score, drift, quality")
    print("Mode 2: Text-to-SQL    — population analytics (aggregate only)")
    print("Mode 3: Diagnostic     — batch fail, root cause, validation rule")
    print("พิมพ์ 'reload' เพื่อโหลด platform context ใหม่")
    print("พิมพ์ 'exit' เพื่อออก\n")

    ensure_table_exists()

    print("กำลังโหลด Platform Context...")
    platform_context = load_context()
    print("โหลดสำเร็จ\n")

    while True:
        question = input("คุณ: ").strip()

        if not question:
            continue

        if question.lower() == "exit":
            print("ออกจาก AI Copilot")
            break

        if question.lower() == "reload":
            print("กำลัง Reload Context...")
            platform_context = load_context()
            print("Reload สำเร็จ\n")
            continue

        print("AI กำลังวิเคราะห์...")
        answer = ask(question, platform_context)
        print(f"\nAI: {answer}\n")


if __name__ == "__main__":
    run_cli()
