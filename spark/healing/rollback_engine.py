"""
Two rollback mechanisms:
1. PostgreSQL rollback — delete from synthea.* WHERE batch_id=%s
2. Nessie rollback — revert Iceberg branch to a previous commit hash

Both are idempotent and safe to retry.
"""
import logging
import os

import requests

logger = logging.getLogger(__name__)

NESSIE_URL = os.getenv("NESSIE_URL", "http://nessie:19120/api/v2")

_SYNTHEA_TABLES = [
    "synthea.patients",
    "synthea.conditions",
    "synthea.encounters",
    "synthea.medications",
    "synthea.observations",
]


def rollback_postgres(batch_id: str, hook) -> dict:
    """
    Delete all synthea.* rows for this batch_id.
    Preserves pipeline.incidents and pipeline.quarantine for audit trail.
    Returns counts of deleted rows per table.
    """
    deleted = {}
    for table in _SYNTHEA_TABLES:
        rows = hook.get_records(
            f"SELECT COUNT(*) FROM {table} WHERE batch_id = %s",
            parameters=(batch_id,),
        )
        count_before = rows[0][0] if rows else 0
        if count_before > 0:
            hook.run(f"DELETE FROM {table} WHERE batch_id = %s", parameters=(batch_id,))
        deleted[table] = count_before

    logger.info(f"PostgreSQL rollback for batch={batch_id}: {deleted}")
    return {"batch_id": batch_id, "deleted_by_table": deleted, "status": "rolled_back"}


def get_last_good_nessie_hash(branch: str = "main") -> str | None:
    """Return the current HEAD hash of a Nessie branch, or None on failure."""
    try:
        resp = requests.get(f"{NESSIE_URL}/trees/{branch}", timeout=10)
        resp.raise_for_status()
        return resp.json()["reference"]["hash"]
    except Exception as exc:
        logger.warning(f"Could not fetch Nessie hash for branch={branch}: {exc}")
        return None


def rollback_nessie(branch: str, to_hash: str) -> dict:
    """
    Reassign a Nessie branch HEAD to a previous hash.
    Uses PUT /api/v2/trees/{branch} with the target hash.
    HIGH risk — should only be called after human approval gate.
    """
    try:
        current_hash = get_last_good_nessie_hash(branch)
        resp = requests.put(
            f"{NESSIE_URL}/trees/{branch}",
            json={
                "type": "BRANCH",
                "name": branch,
                "hash": to_hash,
            },
            timeout=30,
        )
        resp.raise_for_status()
        logger.info(f"Nessie rollback: branch={branch} {current_hash[:12] if current_hash else '?'} → {to_hash[:12]}")
        return {"branch": branch, "from_hash": current_hash, "to_hash": to_hash, "status": "rolled_back"}
    except Exception as exc:
        logger.error(f"Nessie rollback failed for branch={branch}: {exc}")
        return {"branch": branch, "to_hash": to_hash, "status": "failed", "error": str(exc)}
