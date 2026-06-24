"""
Validates a batch result against catalog.contracts quality_gates.
Called from healing/orchestrator.py after verification to enforce data contracts.
"""
import logging
import psycopg2.extras

logger = logging.getLogger(__name__)


def check_contract(dataset_name: str, batch_id: str, hook) -> dict:
    """
    Fetch the active contract for dataset_name and compare against pipeline.quality.
    Returns {passed: bool, violations: list[str]}.
    """
    # Fetch contract
    rows = hook.get_records(
        """
        SELECT c.quality_gates
        FROM catalog.contracts c
        JOIN catalog.datasets d ON d.dataset_id = c.dataset_id
        WHERE d.name = %s
        ORDER BY c.effective_date DESC
        LIMIT 1
        """,
        parameters=(dataset_name,),
    )

    if not rows or not rows[0][0]:
        return {"passed": True, "violations": [], "note": "No contract found — check skipped"}

    import json
    gates = rows[0][0] if isinstance(rows[0][0], dict) else json.loads(rows[0][0])

    # Fetch current quality metrics
    quality_rows = hook.get_records(
        """
        SELECT quarantine_rate, healing_rate, total_rows
        FROM pipeline.quality
        WHERE batch_id = %s AND table_name = %s
        ORDER BY created_at DESC
        LIMIT 1
        """,
        parameters=(batch_id, dataset_name),
    )

    if not quality_rows:
        return {"passed": True, "violations": [], "note": "No quality data for this batch"}

    quarantine_rate = float(quality_rows[0][0] or 0)
    violations = []

    max_q = gates.get("max_quarantine_rate")
    if max_q is not None and quarantine_rate > float(max_q):
        violations.append(
            f"quarantine_rate={quarantine_rate:.4f} exceeds contract max={max_q}"
        )

    max_null = gates.get("max_null_rate")
    if max_null is not None:
        healing_rate = float(quality_rows[0][1] or 0)
        if healing_rate > float(max_null):
            violations.append(
                f"healing_rate={healing_rate:.4f} exceeds contract max_null_rate={max_null}"
            )

    passed = len(violations) == 0
    if not passed:
        logger.warning(f"Contract violations for {dataset_name}: {violations}")

    return {"passed": passed, "violations": violations}
