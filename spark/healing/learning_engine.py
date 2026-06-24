"""
Updates pipeline.recovery_strategies success_rate using an exponential moving average
after each incident outcome. Also marks the incident as resolved.
"""
import logging
from datetime import datetime, timezone

logger = logging.getLogger(__name__)

_REWARD_MAP = {"SUCCESS": 1.0, "VERIFIED": 1.0, "PARTIAL": 0.5, "FAILED": 0.0}
_EMA_ALPHA = 0.3  # weight for new observation: new_rate = (1-α)*old + α*reward


def update_strategy_success_rate(strategy_id: int, outcome: str, hook) -> None:
    """Apply EMA to update the strategy's success_rate and increment attempt_count."""
    reward = _REWARD_MAP.get(outcome, 0.0)

    rows = hook.get_records(
        "SELECT success_rate FROM pipeline.recovery_strategies WHERE strategy_id = %s",
        parameters=(strategy_id,),
    )
    if not rows:
        logger.warning(f"Strategy {strategy_id} not found — skipping learning update.")
        return

    old_rate = float(rows[0][0])
    new_rate = round((1 - _EMA_ALPHA) * old_rate + _EMA_ALPHA * reward, 4)

    hook.run(
        """
        UPDATE pipeline.recovery_strategies
        SET success_rate = %s,
            attempt_count = attempt_count + 1,
            updated_at = NOW()
        WHERE strategy_id = %s
        """,
        parameters=(new_rate, strategy_id),
    )
    logger.info(f"Strategy {strategy_id}: success_rate {old_rate:.4f} → {new_rate:.4f} (outcome={outcome})")


def resolve_incident(incident_id: str, outcome: str, verification_result: str, hook) -> None:
    """Mark an incident as resolved with final outcome and verification result."""
    hook.run(
        """
        UPDATE pipeline.incidents
        SET outcome = %s,
            verification_result = %s,
            resolved_at = NOW()
        WHERE incident_id = %s::uuid
        """,
        parameters=(outcome, verification_result, incident_id),
    )
    logger.info(f"Incident {incident_id} resolved: outcome={outcome}, verification={verification_result}")
