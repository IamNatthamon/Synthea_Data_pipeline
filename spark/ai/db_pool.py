import os

from psycopg2 import pool


# Connection pools — แยกตาม user เพราะ permission ต่างกัน
# minconn=1, maxconn=5 — เพียงพอสำหรับ single-user demo
# แต่ใช้ pool เพื่อไม่ให้เปิด connection ใหม่ทุกครั้ง (production pattern)

_READONLY_POOL: pool.SimpleConnectionPool | None = None
_WRITE_POOL: pool.SimpleConnectionPool | None = None


def _get_readonly_pool() -> pool.SimpleConnectionPool:
    global _READONLY_POOL

    if _READONLY_POOL is None:
        _READONLY_POOL = pool.SimpleConnectionPool(
            minconn=1,
            maxconn=5,
            host=os.getenv("POSTGRES_HOST", "localhost"),
            port=5432,
            database="airflow",
            user="ai_readonly",
            password="readonly123",
        )

    return _READONLY_POOL


def _get_write_pool() -> pool.SimpleConnectionPool:
    global _WRITE_POOL

    if _WRITE_POOL is None:
        _WRITE_POOL = pool.SimpleConnectionPool(
            minconn=1,
            maxconn=5,
            host=os.getenv("POSTGRES_HOST", "localhost"),
            port=5432,
            database="airflow",
            user="airflow",
            password="airflow",
        )

    return _WRITE_POOL


# Context manager — ขอ connection จาก pool, คืนกลับเสมอแม้ error
class ReadonlyConnection:
    def __enter__(self):
        self._pool = _get_readonly_pool()
        self._conn = self._pool.getconn()
        return self._conn

    def __exit__(self, exc_type, exc_val, exc_tb):
        self._pool.putconn(self._conn)


class WriteConnection:
    def __enter__(self):
        self._pool = _get_write_pool()
        self._conn = self._pool.getconn()
        return self._conn

    def __exit__(self, exc_type, exc_val, exc_tb):
        self._pool.putconn(self._conn)