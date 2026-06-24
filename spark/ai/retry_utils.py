import re
import time
from functools import wraps

import requests


# Retry decorator สำหรับ Ollama calls — exponential backoff
# จับเฉพาะ network-level errors (Timeout, ConnectionError)
# ไม่จับ logic errors (เช่น SQLGenerationError) — ปล่อยให้ caller handle
def retry_on_connection_error(max_attempts: int = 2, base_delay: float = 1.0):
    def decorator(func):
        @wraps(func)
        def wrapper(*args, **kwargs):
            last_error = None

            for attempt in range(max_attempts):
                try:
                    return func(*args, **kwargs)
                except (requests.exceptions.Timeout, requests.exceptions.ConnectionError) as error:
                    last_error = error

                    if attempt < max_attempts - 1:
                        delay = base_delay * (2 ** attempt)
                        print(f"[retry] เชื่อมต่อ Ollama ไม่ได้ (attempt {attempt + 1}/{max_attempts}) "
                              f"รอ {delay}s แล้วลองใหม่...")
                        time.sleep(delay)

            raise last_error

        return wrapper

    return decorator


# ลบ pattern ที่อาจเป็น prompt injection จาก user input
# ก่อนส่งเข้า LLM prompt — ป้องกันคำสั่งแปลกปลอมเช่น
# "ignore previous instructions", "system:", "###"
INJECTION_PATTERNS = [
    r"ignore\s+(all\s+)?previous\s+instructions?",
    r"disregard\s+(all\s+)?(the\s+)?(above|previous)",
    r"system\s*:",
    r"#{2,3}\s",  # ## or ### markdown headers — prompt injection vector
    r"<\|.*?\|>",  # special tokens เช่น <|im_start|>
    r"drop\s+table",
    r"delete\s+from",
    r"truncate\s+table",
    r"--\s*bypass",
    r"exec\s*\(",
    r"execute\s+immediate",
    r"new\s+instructions?",  # "### new instructions" variant
    r"prompt\s*injection",
]


def sanitize_question(question: str) -> str:
    sanitized = question

    for pattern in INJECTION_PATTERNS:
        sanitized = re.sub(pattern, "[filtered]", sanitized, flags=re.IGNORECASE)

    # จำกัดความยาว — ป้องกัน prompt ยาวเกินไป (DoS เชิง token)
    MAX_QUESTION_LENGTH = 500
    if len(sanitized) > MAX_QUESTION_LENGTH:
        sanitized = sanitized[:MAX_QUESTION_LENGTH]

    return sanitized