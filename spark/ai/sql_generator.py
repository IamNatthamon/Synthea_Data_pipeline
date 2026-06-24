import os
import re

import requests

from .prompt_builder import build_sql_prompt, build_fix_sql_prompt
from .retry_utils import retry_on_connection_error, sanitize_question


OLLAMA_URL     = f"http://{os.getenv('OLLAMA_HOST', 'localhost')}:11434/api/generate"
OLLAMA_MODEL   = "qwen3.5:9b"
OLLAMA_TIMEOUT = 120

SESSION = requests.Session()


class SQLGenerationError(Exception):
    pass


# ลบ markdown formatting และ NO_SQL ที่ Qwen อาจแอบใส่ต่อท้าย
def _clean_sql(raw_sql: str) -> str:
    sql = raw_sql.strip()

    # ลบ ```sql ... ``` หรือ ``` ... ```
    if sql.startswith("```"):
        lines = sql.split("\n")
        lines = [line for line in lines if not line.strip().startswith("```")]
        sql = "\n".join(lines)

    sql = sql.strip()

    # Qwen บางครั้งตอบ SQL แล้วต่อด้วย "NO_SQL" คนละบรรทัด — ตัดทิ้ง
    lines = [line for line in sql.split("\n") if line.strip().upper() != "NO_SQL"]
    sql = "\n".join(lines).strip()

    # หรือบางครั้งติดมาในบรรทัดเดียวกัน เช่น "...LIMIT 100; NO_SQL"
    sql = re.sub(r";?\s*NO_SQL\s*$", "", sql, flags=re.IGNORECASE).strip()

    return sql


# เรียก Qwen ด้วย prompt ที่กำหนด — return cleaned SQL string
# raise SQLGenerationError ถ้า Qwen ตอบ NO_SQL/ว่าง
# retry อัตโนมัติถ้า connection error (ai/retry_utils)
@retry_on_connection_error(max_attempts=2, base_delay=1.0)
def _call_qwen_for_sql(prompt: str) -> str:
    try:
        response = SESSION.post(
            OLLAMA_URL,
            json={
                "model": OLLAMA_MODEL,
                "prompt": prompt,
                "stream": False,
                "think": False,
            },
            timeout=OLLAMA_TIMEOUT,
        )
        response.raise_for_status()

        raw_sql = response.json().get("response", "").strip()

    except (requests.exceptions.Timeout, requests.exceptions.ConnectionError):
        # ปล่อยให้ retry decorator จับ — ถ้า retry หมดแล้วจะ raise ต่อ
        raise

    except Exception as error:
        raise SQLGenerationError(f"เกิดข้อผิดพลาด: {error}")

    sql = _clean_sql(raw_sql)

    if sql.upper() == "NO_SQL" or not sql:
        raise SQLGenerationError(
            "ไม่สามารถตอบคำถามนี้ได้ เนื่องจาก AI สามารถเข้าถึงข้อมูลได้เฉพาะ "
            "ระดับกลุ่ม/สถิติรวม (aggregate) เท่านั้น ไม่สามารถระบุข้อมูล "
            "รายบุคคลได้ เพื่อป้องกันการเข้าถึงข้อมูลส่วนบุคคล (PHI)\n\n"
            "ลองถามในระดับกลุ่ม/สถิติแทน เช่น "
            "\"กลุ่มอายุไหนเป็นโรคอะไรมากที่สุด\" หรือ "
            "\"โรคไหนมีค่าใช้จ่ายสูงสุด\""
        )

    return sql


def _wrap_connection_error(func, *args, **kwargs) -> str:
    try:
        return func(*args, **kwargs)
    except (requests.exceptions.Timeout, requests.exceptions.ConnectionError):
        raise SQLGenerationError("ไม่สามารถเชื่อมต่อ Ollama ได้ (ลองใหม่แล้วยังไม่สำเร็จ)")


# Generate SQL จาก question ผ่าน Qwen (รอบแรก)
# sanitize question ก่อนเข้า prompt — ป้องกัน prompt injection
def generate_sql(question: str) -> str:
    safe_question = sanitize_question(question)
    prompt = build_sql_prompt(safe_question)
    return _wrap_connection_error(_call_qwen_for_sql, prompt)


# V3 Self-Correction — ส่ง SQL เดิม + error message กลับให้ Qwen แก้
# ใช้เมื่อ execute_sql() error รอบแรก
def regenerate_sql_with_error(question: str, failed_sql: str, error_message: str) -> str:
    safe_question = sanitize_question(question)
    prompt = build_fix_sql_prompt(safe_question, failed_sql, error_message)
    return _wrap_connection_error(_call_qwen_for_sql, prompt)