import re

import psycopg2
import psycopg2.extras

from .sql_validator import validate_sql, SQLValidationError
from .db_pool import ReadonlyConnection


QUERY_TIMEOUT_SECONDS = 10


class SQLExecutionError(Exception):
    pass


# ตรวจว่า SQL มี WHERE clause ไหม — ใช้ตัดสินว่าผลลัพธ์ว่าง
# อาจเกิดจาก WHERE filter ผิด (semantic mismatch) ควร retry หรือไม่
def _has_where_clause(sql: str) -> bool:
    return bool(re.search(r"\bWHERE\b", sql, re.IGNORECASE))


# Execute SQL ด้วย read-only user + timeout (ใช้ connection pool)
# return (columns, rows, has_where)
# has_where: True ถ้า SQL มี WHERE clause — ใช้ตัดสินใจ retry ตอนผลว่าง
def execute_sql(sql: str) -> tuple[list, list, bool]:
    # Step 1 — validate ก่อนเสมอ
    try:
        safe_sql = validate_sql(sql)
    except SQLValidationError as error:
        raise SQLExecutionError(f"SQL ไม่ผ่านการตรวจสอบ: {error}")

    has_where = _has_where_clause(safe_sql)

    # Step 2 — execute ผ่าน connection pool (read-only user)
    with ReadonlyConnection() as conn:
        try:
            with conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cursor:
                # ตั้ง timeout ระดับ session
                cursor.execute(f"SET statement_timeout = '{QUERY_TIMEOUT_SECONDS}s'")

                cursor.execute(safe_sql)

                columns = [desc[0] for desc in cursor.description]
                rows = [dict(row) for row in cursor.fetchall()]

                return columns, rows, has_where

        except psycopg2.errors.QueryCanceled:
            conn.rollback()
            raise SQLExecutionError(f"Query ใช้เวลานานเกิน {QUERY_TIMEOUT_SECONDS} วินาที")

        except psycopg2.errors.InsufficientPrivilege:
            conn.rollback()
            raise SQLExecutionError("ไม่มีสิทธิ์เข้าถึงข้อมูลนี้")

        except psycopg2.Error as error:
            conn.rollback()
            raise SQLExecutionError(f"Database error: {error}")