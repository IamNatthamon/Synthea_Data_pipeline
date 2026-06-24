"""
CRUD operations for catalog.datasets and catalog.columns.
All reads use ReadonlyConnection; writes use WriteConnection.
"""
import json
import psycopg2.extras

from spark.ai.db_pool import ReadonlyConnection, WriteConnection


def register_dataset(
    name: str,
    description: str = "",
    owner: str = "",
    tags: list[str] | None = None,
    classification: str = "INTERNAL",
    sla_hours: int | None = None,
) -> str:
    """Insert or update a dataset. Returns dataset_id as string."""
    with WriteConnection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO catalog.datasets (name, description, owner, tags, classification, sla_hours)
                VALUES (%s, %s, %s, %s, %s, %s)
                ON CONFLICT (name) DO UPDATE SET
                    description    = EXCLUDED.description,
                    owner          = EXCLUDED.owner,
                    tags           = EXCLUDED.tags,
                    classification = EXCLUDED.classification,
                    sla_hours      = EXCLUDED.sla_hours
                RETURNING dataset_id::text
                """,
                (name, description, owner, tags or [], classification, sla_hours),
            )
            dataset_id = cur.fetchone()[0]
        conn.commit()
    return dataset_id


def register_column(
    dataset_id: str,
    column_name: str,
    data_type: str = "",
    description: str = "",
    pii_flag: bool = False,
    nullable: bool = True,
) -> None:
    with WriteConnection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO catalog.columns (dataset_id, column_name, data_type, description, pii_flag, nullable)
                VALUES (%s::uuid, %s, %s, %s, %s, %s)
                ON CONFLICT (dataset_id, column_name) DO UPDATE SET
                    data_type   = EXCLUDED.data_type,
                    description = EXCLUDED.description,
                    pii_flag    = EXCLUDED.pii_flag,
                    nullable    = EXCLUDED.nullable
                """,
                (dataset_id, column_name, data_type, description, pii_flag, nullable),
            )
        conn.commit()


def get_dataset(name: str) -> dict | None:
    with ReadonlyConnection() as conn:
        with conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
            cur.execute(
                """
                SELECT d.dataset_id::text, d.name, d.description, d.owner,
                       d.tags, d.classification, d.sla_hours, d.created_at,
                       json_agg(json_build_object(
                           'column_name', c.column_name,
                           'data_type', c.data_type,
                           'pii_flag', c.pii_flag,
                           'nullable', c.nullable
                       )) FILTER (WHERE c.column_id IS NOT NULL) AS columns
                FROM catalog.datasets d
                LEFT JOIN catalog.columns c ON c.dataset_id = d.dataset_id
                WHERE d.name = %s
                GROUP BY d.dataset_id
                """,
                (name,),
            )
            row = cur.fetchone()
            return dict(row) if row else None


def list_datasets(search: str | None = None) -> list[dict]:
    with ReadonlyConnection() as conn:
        with conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
            if search:
                cur.execute(
                    """
                    SELECT dataset_id::text, name, description, owner, tags, classification, sla_hours
                    FROM catalog.datasets
                    WHERE name ILIKE %s OR description ILIKE %s
                    ORDER BY name
                    LIMIT 50
                    """,
                    (f"%{search}%", f"%{search}%"),
                )
            else:
                cur.execute(
                    """
                    SELECT dataset_id::text, name, description, owner, tags, classification, sla_hours
                    FROM catalog.datasets
                    ORDER BY name
                    LIMIT 50
                    """
                )
            return [dict(r) for r in cur.fetchall()]
