"""
After a recovery action, verify whether the quality improved for the affected table.
Uses pipeline.quality to compare pre/post quarantine rates.
"""


def verify_recovery(
    batch_id: str,
    table_name: str,
    pre_quarantine_rate: float,
    hook,
) -> str:
    """
    Returns 'VERIFIED' | 'PARTIAL' | 'FAILED'.
    Queries pipeline.quality for the most recent row for this batch+table.
    """
    rows = hook.get_records(
        """
        SELECT quarantine_rate
        FROM pipeline.quality
        WHERE batch_id = %s AND table_name = %s
        ORDER BY created_at DESC
        LIMIT 1
        """,
        parameters=(batch_id, table_name),
    )

    if not rows:
        # No post-action quality row exists — cannot verify
        return "FAILED"

    post_quarantine_rate = float(rows[0][0] or 0)

    if post_quarantine_rate == 0 and pre_quarantine_rate == 0:
        return "VERIFIED"

    if pre_quarantine_rate == 0:
        # Was clean before, now dirty
        return "FAILED"

    if post_quarantine_rate < pre_quarantine_rate * 0.5:
        return "VERIFIED"
    elif post_quarantine_rate < pre_quarantine_rate:
        return "PARTIAL"
    else:
        return "FAILED"
