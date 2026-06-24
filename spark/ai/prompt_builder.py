from .schema_loader import get_relevant_schema
from .example_retriever import retrieve_examples, format_examples_for_prompt


def build_sql_prompt(question: str) -> str:
    schema = get_relevant_schema(question)

    examples = retrieve_examples(question, top_k=3)
    examples_text = format_examples_for_prompt(examples)

    return f"""
คุณคือ PostgreSQL Expert สำหรับ Healthcare Data Platform

กฎสำคัญ
- ตอบด้วย SQL statement เดียวเท่านั้น ห้ามมีหลาย statement (ห้ามมี ; มากกว่า 1 ตัว)
- ห้ามมี markdown, backtick (```), หรือคำอธิบายใด ๆ
- ต้องมี FROM table จริงจาก Schema ที่กำหนดให้เท่านั้น
  ห้ามใช้ VALUES, subquery แบบ literal, หรือสร้างตารางขึ้นมาเอง
- ใช้ได้เฉพาะ tables และ columns ที่กำหนดให้เท่านั้น
- ห้ามใช้ SELECT *
- ต้องเป็น SELECT statement เท่านั้น
- ใส่ LIMIT เสมอ (ไม่เกิน 100)
- ถ้า column ใดมีทั้ง _code และ _description (เช่น condition_code,
  condition_description) ให้เลือก _description เสมอสำหรับแสดงผล
  เพราะ _code อ่านไม่ออกและไม่มีความหมายต่อผู้ใช้
- ถ้าคำถามไม่สามารถตอบได้จาก schema ที่ให้ ให้ตอบว่า: NO_SQL

=== Schema ===
{schema}

{examples_text}

=== คำถาม ===
{question}

=== SQL ===
""".strip()


# V3 Self-Correction — ส่ง SQL เดิม + error กลับให้ Qwen แก้ไขรอบเดียว
def build_fix_sql_prompt(question: str, failed_sql: str, error_message: str) -> str:
    schema = get_relevant_schema(question)

    return f"""
คุณคือ PostgreSQL Expert สำหรับ Healthcare Data Platform

SQL ที่สร้างไปก่อนหน้านี้มี error เมื่อรันจริง
กรุณาแก้ SQL ให้ถูกต้อง โดยใช้ schema ที่กำหนดให้เท่านั้น

กฎสำคัญ
- ตอบด้วย SQL statement เดียวเท่านั้น ห้ามมีหลาย statement (ห้ามมี ; มากกว่า 1 ตัว)
- ห้ามมี markdown, backtick (```), หรือคำอธิบายใด ๆ
- ต้องมี FROM table จริงจาก Schema ที่กำหนดให้เท่านั้น
- ใช้ได้เฉพาะ tables และ columns ที่กำหนดให้เท่านั้น
- ห้ามใช้ SELECT *
- ต้องเป็น SELECT statement เท่านั้น
- ใส่ LIMIT เสมอ (ไม่เกิน 100)
- ORDER BY ต้องใช้ column ที่อยู่ใน SELECT หรือ aggregate function เท่านั้น
  (ห้าม ORDER BY column ที่ไม่ได้ SELECT มาเมื่อมี GROUP BY)
- ถ้าแก้ไม่ได้จริงๆ ให้ตอบว่า: NO_SQL

=== Schema ===
{schema}

=== คำถาม ===
{question}

=== SQL เดิมที่ error ===
{failed_sql}

=== Error message ===
{error_message}

=== SQL ที่แก้แล้ว ===
""".strip()


# columns ที่ไม่ต้องโชว์ให้ user เห็นใน final answer
# (ยังใช้ตอน execute SQL ได้ปกติ แค่ไม่ส่งให้ Qwen ตอน format คำตอบ)
HIDDEN_COLUMNS = {
    "patient_id", "encounter_id", "condition_code",
    "batch_id", "dag_run_id", "record_key", "id",
}


def _strip_hidden_columns(columns: list, rows: list) -> tuple[list, list]:
    visible_columns = [c for c in columns if c.lower() not in HIDDEN_COLUMNS]

    if not visible_columns:
        # ถ้าเหลือ column เดียวที่เป็น id ก็ต้องคงไว้ ไม่งั้นไม่มีข้อมูลเลย
        return columns, rows

    visible_rows = [
        {k: v for k, v in row.items() if k.lower() not in HIDDEN_COLUMNS}
        for row in rows
    ]

    return visible_columns, visible_rows


def build_answer_prompt(question: str, sql: str, columns: list, rows: list) -> str:
    # กรอง id columns ออกก่อนส่งให้ Qwen — กันไม่ให้หลุดมาในคำตอบ
    columns, rows = _strip_hidden_columns(columns, rows)

    result_lines = [f"columns: {columns}"]
    for row in rows[:10]:
        result_lines.append(str(row))
    result_text = "\n".join(result_lines)

    return f"""
คุณคือ AI Copilot สำหรับ Healthcare Data Platform

ตอบคำถามจากผลลัพธ์ SQL ที่ได้มา
ตอบเป็นภาษาไทย กระชับ ชัดเจน
ถ้าผลลัพธ์ว่าง ให้บอกว่าไม่พบข้อมูล

=== คำถาม ===
{question}

=== ผลลัพธ์ ===
{result_text}

=== คำตอบ ===
""".strip()