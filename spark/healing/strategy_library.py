"""
Static strategy registry. Seeded into pipeline.recovery_strategies on first run.
New strategies can be added here; existing ones are not overwritten (ON CONFLICT DO NOTHING).
"""
from __future__ import annotations

STRATEGIES: list[dict] = [
    {
        "strategy_name": "REPROCESS_QUARANTINED",
        "error_type": "missing_required_field",
        "action_steps": [
            {"step": 1, "action": "fetch_quarantine_records", "params": {"error_type": "missing_required_field"}},
            {"step": 2, "action": "attempt_field_imputation", "params": {"source": "related_tables"}},
            {"step": 3, "action": "notify_data_team", "params": {"channel": "smtp", "reason": "manual_review_required"}},
        ],
        "success_rate": 0.65,
        "confidence_score": 0.65,
        "risk_level": "LOW",
    },
    {
        "strategy_name": "QUARANTINE_EXTEND",
        "error_type": "invalid_date",
        "action_steps": [
            {"step": 1, "action": "flag_records_for_manual_review", "params": {"error_type": "invalid_date"}},
            {"step": 2, "action": "notify_data_team", "params": {"channel": "smtp", "reason": "date_format_issue"}},
        ],
        "success_rate": 0.90,
        "confidence_score": 0.90,
        "risk_level": "LOW",
    },
    {
        "strategy_name": "SCHEMA_REPAIR",
        "error_type": "invalid_gender",
        "action_steps": [
            {"step": 1, "action": "normalize_gender_column", "params": {"valid_values": ["M", "F"], "default": None}},
            {"step": 2, "action": "flag_records_for_manual_review", "params": {"error_type": "invalid_gender"}},
        ],
        "success_rate": 0.80,
        "confidence_score": 0.80,
        "risk_level": "LOW",
    },
    {
        "strategy_name": "NESSIE_ROLLBACK",
        "error_type": "orphan_record",
        "action_steps": [
            {"step": 1, "action": "get_last_good_nessie_hash", "params": {"branch": "main"}},
            {"step": 2, "action": "rollback_nessie_branch", "params": {"branch": "main"}},
            {"step": 3, "action": "reprocess_batch", "params": {}},
        ],
        "success_rate": 0.75,
        "confidence_score": 0.70,
        "risk_level": "HIGH",
    },
]


def seed_strategies(hook) -> int:
    """Insert strategies into pipeline.recovery_strategies. Returns number of rows inserted."""
    import json

    inserted = 0
    for s in STRATEGIES:
        rows = hook.get_records(
            "SELECT COUNT(*) FROM pipeline.recovery_strategies WHERE strategy_name = %s",
            parameters=(s["strategy_name"],),
        )
        if rows[0][0] == 0:
            hook.run(
                """
                INSERT INTO pipeline.recovery_strategies
                    (strategy_name, error_type, action_steps, success_rate, confidence_score, risk_level)
                VALUES (%s, %s, %s::jsonb, %s, %s, %s)
                """,
                parameters=(
                    s["strategy_name"],
                    s["error_type"],
                    json.dumps(s["action_steps"]),
                    s["success_rate"],
                    s["confidence_score"],
                    s["risk_level"],
                ),
            )
            inserted += 1
    return inserted


def get_best_strategy(hook, error_type: str, allow_high_risk: bool = False) -> dict | None:
    """Return the highest-confidence strategy for an error_type, excluding CRITICAL risk by default."""
    risk_filter = "AND risk_level != 'CRITICAL'" if not allow_high_risk else ""
    rows = hook.get_records(
        f"""
        SELECT strategy_id, strategy_name, error_type, action_steps,
               success_rate, confidence_score, risk_level, attempt_count
        FROM pipeline.recovery_strategies
        WHERE error_type = %s {risk_filter}
        ORDER BY (success_rate * confidence_score) DESC
        LIMIT 1
        """,
        parameters=(error_type,),
    )
    if not rows:
        return None
    r = rows[0]
    import json
    return {
        "strategy_id": r[0],
        "strategy_name": r[1],
        "error_type": r[2],
        "action_steps": json.loads(r[3]) if isinstance(r[3], str) else r[3],
        "success_rate": float(r[4]),
        "confidence_score": float(r[5]),
        "risk_level": r[6],
        "attempt_count": r[7],
    }
