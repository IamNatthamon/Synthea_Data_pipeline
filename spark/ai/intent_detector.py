from .qwen_client import call_qwen_safe


# === ชั้นที่ 1 — แยก 3 กลุ่มหลัก ===
PLATFORM_KEYWORDS = [
    "health score", "health", "สุขภาพ", "drift", "quality score",
    "dq score", "table ไหน", "null", "row count", "สถิติ", "statistics",
]

DIAGNOSTIC_KEYWORDS = [
    "batch", "fail", "ทำไม", "root cause", "สาเหตุ",
    "validation rule", "แนะนำ", "ควรแก้", "error",
]

DATA_KEYWORDS = [
    "patient", "ผู้ป่วย", "condition", "โรค", "cost", "ค่าใช้จ่าย",
    "ยา", "medication", "age", "อายุ", "gender", "เพศ",
]


# === ชั้นที่ 2 — แยก diagnostic เป็น log / bug / validation ===
LOG_KEYWORDS = [
    "batch ไหน", "batch อะไร", "fail วันนี้", "run ไหน", "quarantine rate",
]

BUG_KEYWORDS = [
    "ทำไม fail", "root cause", "สาเหตุ", "error type", "วิเคราะห์ error",
]

VALIDATION_KEYWORDS = [
    "validation rule", "แนะนำ", "ควรแก้", "ควรเพิ่ม rule", "repair logic",
]


def _score(question_lower: str, keywords: list[str]) -> int:
    return sum(1 for kw in keywords if kw in question_lower)


# คืน "platform" / "diagnostic" / "data"
def _rule_based_main_intent(question: str) -> str | None:
    question_lower = question.lower()

    scores = {
        "platform":   _score(question_lower, PLATFORM_KEYWORDS),
        "diagnostic": _score(question_lower, DIAGNOSTIC_KEYWORDS),
        "data":       _score(question_lower, DATA_KEYWORDS),
    }

    max_score = max(scores.values())

    if max_score == 0:
        return None

    # ถ้ามากกว่า 1 กลุ่มได้คะแนนสูงสุดเท่ากัน — ไม่ชัดเจน ให้ LLM ช่วย
    top_groups = [k for k, v in scores.items() if v == max_score]
    if len(top_groups) > 1:
        return None

    return top_groups[0]


def _llm_main_intent(question: str) -> str:
    prompt = f"""
จำแนกคำถามนี้เป็น 1 ใน 3 ประเภท ตอบคำเดียวเท่านั้น

PLATFORM   = คำถามเกี่ยวกับสุขภาพ pipeline โดยรวม, drift, health score, table statistics
DIAGNOSTIC = คำถามเกี่ยวกับ batch ที่ fail, root cause, ทำไม fail, แนะนำ validation rule
DATA       = คำถามเกี่ยวกับข้อมูล patient, condition, cost, medication

คำถาม: {question}

ตอบ (PLATFORM, DIAGNOSTIC, หรือ DATA):
""".strip()

    answer = call_qwen_safe(prompt).upper()

    if "DIAGNOSTIC" in answer:
        return "diagnostic"
    if "DATA" in answer:
        return "data"
    return "platform"


# คืน "platform", "diagnostic", หรือ "data"
def detect_intent(question: str) -> str:
    rule_result = _rule_based_main_intent(question)

    if rule_result is not None:
        return rule_result

    return _llm_main_intent(question)


# คืน "log", "bug", หรือ "validation" — เรียกเมื่อ intent == "diagnostic"
def detect_diagnostic_type(question: str) -> str:
    question_lower = question.lower()

    scores = {
        "log":        _score(question_lower, LOG_KEYWORDS),
        "bug":        _score(question_lower, BUG_KEYWORDS),
        "validation": _score(question_lower, VALIDATION_KEYWORDS),
    }

    max_score = max(scores.values())

    if max_score == 0:
        # default — ถ้าไม่ชัดเจน ใช้ log analyzer (broad overview)
        return "log"

    for diagnostic_type, score in scores.items():
        if score == max_score:
            return diagnostic_type

    return "log"