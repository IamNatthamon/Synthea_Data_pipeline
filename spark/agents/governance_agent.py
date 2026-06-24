"""
Governance Agent — risk scoring and approval gate enforcement.
Stub in Phase 9; fully implemented in Phase 14 when governance/ module exists.
"""
import logging

from spark.agents.base_agent import BaseAgent
from spark.agents.models import AgentTask, AgentResult

logger = logging.getLogger(__name__)


class GovernanceAgent(BaseAgent):
    name = "governance"

    def run(self, task: AgentTask) -> AgentResult:
        action_type = task.inputs.get("action_type", "")
        context = task.inputs.get("context", {})

        try:
            from spark.governance.risk_scorer import score_action
            risk_level = score_action(action_type, context)
            requires_approval = risk_level in ("HIGH", "CRITICAL")
            return AgentResult(
                task_id=task.task_id,
                agent_name=self.name,
                outputs={
                    "action_type": action_type,
                    "risk_level": risk_level,
                    "requires_approval": requires_approval,
                },
                confidence=0.90,
                status="success",
            )
        except ImportError:
            # Phase 14 not yet deployed — default to LOW risk
            return AgentResult(
                task_id=task.task_id,
                agent_name=self.name,
                outputs={
                    "action_type": action_type,
                    "risk_level": "LOW",
                    "requires_approval": False,
                    "note": "Governance module pending (Phase 14)",
                },
                confidence=0.5,
                status="partial",
            )
        except Exception as exc:
            logger.error(f"GovernanceAgent failed: {exc}")
            return AgentResult(
                task_id=task.task_id,
                agent_name=self.name,
                status="failed",
                error_message=str(exc),
            )
