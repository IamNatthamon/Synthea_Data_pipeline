"""
Retrieve similar content from pipeline.embeddings using pgvector cosine similarity.
Mirrors the pattern in spark/ai/example_retriever.py.
"""
import psycopg2.extras

from spark.ai.db_pool import ReadonlyConnection
from spark.rag.embedder import embed_text


def retrieve_similar(
    query: str,
    content_type: str | None = None,
    top_k: int = 5,
    threshold: float = 0.60,
) -> list[dict]:
    """
    Return top_k documents similar to query with similarity >= threshold.
    Optionally filter by content_type (documentation|metadata|incident|recovery|runbook|schema|business).
    """
    embedding = embed_text(query)

    with ReadonlyConnection() as conn:
        with conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
            if content_type:
                cur.execute(
                    """
                    SELECT
                        content_type,
                        content_key,
                        content_text,
                        metadata,
                        1 - (embedding <=> %s::vector) AS similarity
                    FROM pipeline.embeddings
                    WHERE content_type = %s
                    ORDER BY embedding <=> %s::vector
                    LIMIT %s
                    """,
                    (embedding, content_type, embedding, top_k),
                )
            else:
                cur.execute(
                    """
                    SELECT
                        content_type,
                        content_key,
                        content_text,
                        metadata,
                        1 - (embedding <=> %s::vector) AS similarity
                    FROM pipeline.embeddings
                    ORDER BY embedding <=> %s::vector
                    LIMIT %s
                    """,
                    (embedding, embedding, top_k),
                )

            rows = [dict(r) for r in cur.fetchall()]

    return [r for r in rows if r["similarity"] >= threshold]
