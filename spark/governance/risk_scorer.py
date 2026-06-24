RISK_RULES = {
    "NESSIE_ROLLBACK": "CRITICAL",
    "rollback_nessie_branch": "CRITICAL",
    "SCHEMA_REPAIR": "HIGH",
    "normalize_gender_column": "LOW",
    "REPROCESS_QUARANTINED": "MEDIUM",
    "QUARANTINE_EXTEND": "LOW",
    "flag_records_for_manual_review": "LOW",
    "notify_data_team": "LOW",
}

_RISK_ORDER = {"LOW": 0, "MEDIUM": 1, "HIGH": 2, "CRITICAL": 3}


def score_action(action_type: str, context: dict | None = None) -> str:
    base = RISK_RULES.get(action_type, "MEDIUM")
    level = _RISK_ORDER[base]

    if context and level == _RISK_ORDER["MEDIUM"]:
        record_count = context.get("record_count", 0)
        if record_count and record_count > 1000:
            level = _RISK_ORDER["HIGH"]

    return [k for k, v in _RISK_ORDER.items() if v == level][0]


def requires_approval(risk_level: str) -> bool:
    return _RISK_ORDER.get(risk_level, 0) >= _RISK_ORDER["CRITICAL"]
