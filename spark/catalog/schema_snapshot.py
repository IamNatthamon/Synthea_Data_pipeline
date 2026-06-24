"""
Snapshot the current TABLE_SCHEMAS into catalog.schema_registry.
Detects schema drift by comparing current snapshot to previous version.
"""
import hashlib
import json
import logging

logger = logging.getLogger(__name__)


def take_snapshot(hook) -> dict:
    """
    Snapshot all TABLE_SCHEMAS into catalog.schema_registry.
    Version is the SHA1 hash of the serialized schema (content-addressed).
    Returns {snapshots_taken, drift_detected, changed_tables}.
    """
    from spark.ai.schema_loader import TABLE_SCHEMAS

    snapshots_taken = 0
    changed_tables = []

    for table_name, schema_text in TABLE_SCHEMAS.items():
        # Get dataset_id from catalog
        rows = hook.get_records(
            "SELECT dataset_id::text FROM catalog.datasets WHERE name = %s",
            parameters=(table_name,),
        )
        if not rows:
            continue

        dataset_id = rows[0][0]
        schema_json = json.dumps({"table": table_name, "schema": schema_text})
        version = hashlib.sha1(schema_json.encode()).hexdigest()[:12]

        # Check if this version already exists
        existing = hook.get_records(
            "SELECT registry_id FROM catalog.schema_registry WHERE dataset_id = %s::uuid AND version = %s",
            parameters=(dataset_id, version),
        )

        if not existing:
            hook.run(
                """
                INSERT INTO catalog.schema_registry (dataset_id, schema_snapshot, version)
                VALUES (%s::uuid, %s::jsonb, %s)
                """,
                parameters=(dataset_id, schema_json, version),
            )
            changed_tables.append(table_name)
            snapshots_taken += 1

    drift_detected = len(changed_tables) > 0
    if drift_detected:
        logger.info(f"Schema drift detected in: {changed_tables}")

    return {
        "snapshots_taken": snapshots_taken,
        "drift_detected": drift_detected,
        "changed_tables": changed_tables,
    }
