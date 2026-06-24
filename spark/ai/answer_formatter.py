import os

import requests

from .prompt_builder import build_answer_prompt


OLLAMA_URL     = f"http://{os.getenv('OLLAMA_HOST', 'localhost')}:11434/api/generate"
OLLAMA_MODEL   = "qwen3.5:9b"
OLLAMA_TIMEOUT = 120

SESSION = requests.Session()


# แปลงผลลัพธ์ SQL เป็นคำตอบภาษาธรรมชาติ
# ถ้า LLM ล้มเหลว fallback เป็นการแสดงผลดิบ
def format_answer(question: str, sql: str, columns: list, rows: list) -> str:
    if not rows:
        return "ไม่พบข้อมูลที่ตรงกับคำถาม"

    prompt = build_answer_prompt(question, sql, columns, rows)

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

        answer = response.json().get("response", "").strip()

        if answer:
            return answer

    except Exception:
        pass

    # fallback — แสดงผลดิบถ้า LLM ล้มเหลว
    lines = [f"พบข้อมูล {len(rows)} แถว:"]
    for row in rows[:5]:
        lines.append(str(row))

    return "\n".join(lines)