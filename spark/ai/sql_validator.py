import re


# Tables ที่ AI อนุญาตให้ query ได้เท่านั้น
# DESIGN PRINCIPLE — ทุก table ต้องเป็น AGGREGATE (population-level)
# ไม่มี table ที่มี patient_id / full_name ที่ระบุตัวบุคคลได้
ALLOWED_TABLES = {
    "marts.condition_summary",
    "marts.condition_age_summary",
    "marts.patient_demographic_summary",
    "marts.cost_by_condition_age",
    "pipeline.spark_quality",
    "pipeline.table_statistics",
    "pipeline.data_drift",
    "pipeline.pipeline_health",
}

# Tables ที่ "ต้อง" เป็น aggregate เท่านั้น — ใช้ตรวจซ้ำใน check_query_policy
# (กันกรณีมีคนเผลอเพิ่ม table ใหม่ที่เป็น row-level เข้า ALLOWED_TABLES
#  โดยไม่เพิ่มเข้า set นี้ — จะถูก reject แม้อยู่ใน ALLOWED_TABLES)
AGGREGATE_ONLY_TABLES = {
    "marts.condition_summary",
    "marts.condition_age_summary",
    "marts.patient_demographic_summary",
    "marts.cost_by_condition_age",
}

# Columns ที่ห้าม SELECT โดยตรง แม้ table จะอยู่ใน whitelist ก็ตาม
# เพราะเป็น row-level identifier ที่ระบุตัวบุคคลได้
FORBIDDEN_COLUMNS = {
    "patient_id", "full_name", "first_name", "last_name",
    "ssn", "id", "encounter_id",
}

# Keywords ที่ห้ามมีเด็ดขาด
FORBIDDEN_KEYWORDS = [
    "DROP", "DELETE", "UPDATE", "INSERT",
    "ALTER", "TRUNCATE", "CREATE", "GRANT",
    "REVOKE", "EXEC", "EXECUTE", "CALL",
]

MAX_ROW_LIMIT = 100


class SQLValidationError(Exception):
    pass


# ตรวจว่า SQL ขึ้นต้นด้วย SELECT เท่านั้น
def _check_select_only(sql: str) -> None:
    normalized = sql.strip().upper()

    if not normalized.startswith("SELECT"):
        raise SQLValidationError("อนุญาตเฉพาะ SELECT query เท่านั้น")


# ตรวจว่าไม่มี keyword อันตราย
def _check_forbidden_keywords(sql: str) -> None:
    normalized = sql.upper()

    for keyword in FORBIDDEN_KEYWORDS:
        # ใช้ word boundary เพื่อไม่ match คำที่เป็น substring
        # เช่น "created_at" ไม่ควร match กับ "CREATE"
        pattern = r"\b" + keyword + r"\b"
        if re.search(pattern, normalized):
            raise SQLValidationError(f"พบคำสั่งที่ไม่อนุญาต: {keyword}")


# ตรวจว่า table ที่ใช้อยู่ใน whitelist
def _check_allowed_tables(sql: str) -> list[str]:
    normalized = sql.upper()

    # หา table names หลัง FROM และ JOIN
    pattern = r"(?:FROM|JOIN)\s+([a-zA-Z_][a-zA-Z0-9_.]*)"
    matches = re.findall(pattern, normalized)

    if not matches:
        raise SQLValidationError("ไม่พบ table ใน query")

    allowed_upper = {t.upper() for t in ALLOWED_TABLES}

    for table in matches:
        if table not in allowed_upper:
            raise SQLValidationError(f"Table ไม่ได้รับอนุญาต: {table}")

    return matches


# ตรวจว่าไม่มี SELECT * และไม่มี FORBIDDEN_COLUMNS ใน SELECT clause
def _check_query_policy(sql: str, tables: list[str]) -> None:
    normalized = sql.upper()

    # 1. ทุก table ต้องเป็น aggregate-only
    aggregate_upper = {t.upper() for t in AGGREGATE_ONLY_TABLES}
    for table in tables:
        if table not in aggregate_upper:
            raise SQLValidationError(
                f"Table นี้ไม่ใช่ aggregate table ที่อนุญาตสำหรับ AI: {table}"
            )

    # 2. ห้าม SELECT *
    if re.search(r"SELECT\s+\*", normalized):
        raise SQLValidationError(
            "ห้ามใช้ SELECT * — ต้องระบุ column ที่ต้องการอย่างชัดเจน"
        )

    # 3. ห้ามมีหลาย statement (เช่น "SELECT ...; SELECT ...")
    # ลบ ; ตัวท้ายสุด (ถ้ามี) ก่อนนับ — ; ตัวเดียวที่ท้ายสุดถือว่าปกติ
    stripped = sql.strip().rstrip(";").strip()
    if ";" in stripped:
        raise SQLValidationError(
            "ห้ามมีหลาย SQL statement ใน query เดียว"
        )

    # 4. ห้าม SELECT column ที่เป็น identifier โดยตรง
    # ดึงส่วน SELECT ... FROM ออกมาเพื่อตรวจ column names
    select_clause_match = re.search(r"SELECT\s+(.*?)\s+FROM", normalized, re.DOTALL)
    if select_clause_match:
        select_clause = select_clause_match.group(1)

        for forbidden_col in FORBIDDEN_COLUMNS:
            pattern = r"\b" + forbidden_col.upper() + r"\b"
            if re.search(pattern, select_clause):
                raise SQLValidationError(
                    f"ห้าม SELECT column ที่เป็น identifier: {forbidden_col}"
                )


# ตรวจว่ามี LIMIT และไม่เกิน MAX_ROW_LIMIT
def _check_and_enforce_limit(sql: str) -> str:
    # ลบ ; และ whitespace ท้ายสุด (อาจมีหลายรอบ เช่น "; " หรือ " ;")
    normalized = sql.strip()
    while normalized.endswith(";") or normalized.endswith(" "):
        normalized = normalized.rstrip(";").rstrip()

    upper = normalized.upper()

    limit_match = re.search(r"LIMIT\s+(\d+)", upper)

    if limit_match:
        limit_value = int(limit_match.group(1))
        if limit_value > MAX_ROW_LIMIT:
            # แทนที่ limit เดิมด้วย MAX_ROW_LIMIT
            normalized = re.sub(
                r"LIMIT\s+\d+",
                f"LIMIT {MAX_ROW_LIMIT}",
                normalized,
                flags=re.IGNORECASE,
            )
    else:
        # ไม่มี LIMIT — เพิ่มให้
        normalized += f" LIMIT {MAX_ROW_LIMIT}"

    return normalized


# Entry point — validate และ return SQL ที่ปลอดภัย
def validate_sql(sql: str) -> str:
    sql = sql.strip()

    if not sql:
        raise SQLValidationError("SQL ว่างเปล่า")

    _check_select_only(sql)
    _check_forbidden_keywords(sql)
    tables = _check_allowed_tables(sql)
    _check_query_policy(sql, tables)

    safe_sql = _check_and_enforce_limit(sql)

    return safe_sql

