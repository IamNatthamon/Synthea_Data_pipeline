"""
CRUD for catalog.glossary — healthcare and platform business terms.
"""
import json
import psycopg2.extras

from spark.ai.db_pool import ReadonlyConnection, WriteConnection


def add_term(term: str, definition: str, domain: str = "", aliases: list[str] | None = None) -> int:
    with WriteConnection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO catalog.glossary (term, definition, domain, aliases)
                VALUES (%s, %s, %s, %s::jsonb)
                ON CONFLICT (term) DO UPDATE SET
                    definition = EXCLUDED.definition,
                    domain     = EXCLUDED.domain,
                    aliases    = EXCLUDED.aliases
                RETURNING term_id
                """,
                (term, definition, domain, json.dumps(aliases or [])),
            )
            term_id = cur.fetchone()[0]
        conn.commit()
    return term_id


def lookup_term(query: str) -> dict | None:
    """Search for a term by exact name or alias."""
    with ReadonlyConnection() as conn:
        with conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
            cur.execute(
                """
                SELECT term_id, term, definition, domain, aliases
                FROM catalog.glossary
                WHERE term ILIKE %s
                   OR aliases::text ILIKE %s
                ORDER BY term
                LIMIT 1
                """,
                (f"%{query}%", f"%{query}%"),
            )
            row = cur.fetchone()
            return dict(row) if row else None


def list_terms(domain: str | None = None) -> list[dict]:
    with ReadonlyConnection() as conn:
        with conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
            if domain:
                cur.execute(
                    "SELECT term_id, term, definition, domain FROM catalog.glossary WHERE domain = %s ORDER BY term",
                    (domain,),
                )
            else:
                cur.execute("SELECT term_id, term, definition, domain FROM catalog.glossary ORDER BY term LIMIT 100")
            return [dict(r) for r in cur.fetchall()]
