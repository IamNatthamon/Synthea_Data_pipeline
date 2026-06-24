import psycopg2.extras

from .embedding_client import get_embedding
from .db_pool import ReadonlyConnection


# threshold ความคล้าย — ถ้า similarity สูงกว่านี้ ถือว่า "ตรงคำถามมาก"
# ควรบอก Qwen ให้ใช้ pattern นี้แบบเป๊ะๆ ไม่ต้องคิดใหม่
HIGH_SIMILARITY_THRESHOLD = 0.85


# หา examples ที่ใกล้เคียงกับ question มากที่สุด (cosine similarity ผ่าน pgvector)
def retrieve_examples(question: str, top_k: int = 3) -> list[dict]:
    embedding = get_embedding(question)

    with ReadonlyConnection() as conn:
        with conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cursor:
            cursor.execute("""
                SELECT
                    question, sql_query,
                    1 - (embedding <=> %s::vector) AS similarity
                FROM pipeline.sql_examples
                ORDER BY embedding <=> %s::vector
                LIMIT %s
            """, (embedding, embedding, top_k))

            return [dict(row) for row in cursor.fetchall()]


# format examples เป็น text สำหรับใส่ใน prompt
# ถ้า example แรกมี similarity สูงมาก — เน้นว่า "ใช้ pattern นี้เป๊ะๆ"
def format_examples_for_prompt(examples: list[dict]) -> str:
    if not examples:
        return ""

    top_similarity = examples[0]["similarity"]

    if top_similarity >= HIGH_SIMILARITY_THRESHOLD:
        lines = [
            "=== ตัวอย่างที่ตรงกับคำถามมาก (ใช้ pattern นี้เป๊ะๆ ห้ามคิด SQL ใหม่) ==="
        ]
        lines.append(f"\nQuestion: {examples[0]['question']}")
        lines.append(f"SQL: {examples[0]['sql_query']}")
        lines.append(
            "\nคำถามด้านบนใกล้เคียงกับคำถามที่ผู้ใช้ถามมากที่สุด "
            "ให้ใช้ SQL เดียวกันนี้ (ปรับ column/table ตาม schema ที่ให้เท่านั้นถ้าจำเป็น) "
            "ห้ามเขียน query ที่ซับซ้อนกว่านี้"
        )

        # ตัวอย่างอื่นๆ (รอง) — แสดงเป็น reference เพิ่มเติม
        if len(examples) > 1:
            lines.append("\n=== ตัวอย่างอื่นๆ (reference) ===")
            for ex in examples[1:]:
                lines.append(f"\nQuestion: {ex['question']}")
                lines.append(f"SQL: {ex['sql_query']}")

        return "\n".join(lines)

    # ไม่มี example ที่ตรงมากพอ — แสดงทั้งหมดเป็น reference ทั่วไป
    lines = ["=== ตัวอย่าง Question → SQL ที่ใกล้เคียง (ใช้เป็น reference) ==="]

    for ex in examples:
        lines.append(f"\nQuestion: {ex['question']}")
        lines.append(f"SQL: {ex['sql_query']}")

    return "\n".join(lines)