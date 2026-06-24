import os

import requests

from .retry_utils import retry_on_connection_error


OLLAMA_URL     = f"http://{os.getenv('OLLAMA_HOST', 'localhost')}:11434/api/generate"
OLLAMA_MODEL   = "qwen3.5:9b"
OLLAMA_TIMEOUT = 120

SESSION = requests.Session()


# เรียก Qwen ด้วย prompt — return response text
# retry อัตโนมัติถ้า connection error/timeout (2 attempts, exponential backoff)
# ถ้า retry หมดแล้วยัง fail → return error message ภาษาไทย (ไม่ raise)
# ใช้สำหรับ "best effort" calls เช่น log_analyzer, bug_investigator
# ที่ต้องการ fallback message แทนการ crash
@retry_on_connection_error(max_attempts=2, base_delay=1.0)
def _call_qwen(prompt: str) -> str:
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
    return response.json().get("response", "").strip()


def call_qwen_safe(prompt: str) -> str:
    try:
        return _call_qwen(prompt)

    except requests.exceptions.Timeout:
        return "AI ตอบช้าเกินไป กรุณาลองใหม่อีกครั้ง"

    except requests.exceptions.ConnectionError:
        return "ไม่สามารถเชื่อมต่อ Ollama ได้ (ลองใหม่แล้วยังไม่สำเร็จ)"

    except Exception as error:
        return f"เกิดข้อผิดพลาด: {error}"