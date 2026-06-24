"""
Recovery Agent — selects and optionally executes a recovery strategy.
Can run standalone (outside DAG context) using WriteConnection.
"""
import logging

from spark.agents.base_agent import BaseAgent
from spark.agents.models import AgentTask, AgentResult

logger = logging.getLogger(__name__)


class RecoveryAgent(BaseAgent):
    name = "recovery"

    def run(self, task: AgentTask) -> AgentResult:
        batch_id = task.inputs.get("batch_id", "")
        dag_run_id = task.inputs.get("dag_run_id", "")
        execute = task.inputs.get("execute", False)

        try:
            from spark.healing.strategy_library import get_best_strategy
            error_type = task.inputs.get("error_type", "")

            # Hook-free strategy lookup via WriteConnection
            from spark.ai.db_pool import WriteConnection
            import psycopg2.extras

            class _HookShim:
                def get_records(self, sql, parameters=()):
                    with WriteConnection() as conn:
                        with conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
                            cur.execute(sql, parameters)
                            return [tuple(r) for r in cur.fetchall()]
                def run(self, sql, parameters=()):
                    with WriteConnection() as conn:
                        with conn.cursor() as cur:
                            cur.execute(sql, parameters)
                        conn.commit()

            hook_shim = _HookShim()
            strategy = get_best_strategy(hook_shim, error_type, allow_high_risk=False)

            outputs = {
                "strategy": strategy,
                "executed": False,
            }

            if execute and strategy and batch_id:
                from spark.healing.orchestrator import trigger_self_healing
                result = trigger_self_healing(batch_id, dag_run_id, hook_shim)
                outputs["executed"] = True
                outputs["healing_result"] = result

            return AgentResult(
                task_id=task.task_id,
                agent_name=self.name,
                outputs=outputs,
                evidence=[strategy] if strategy else [],
                confidence=float(strategy["confidence_score"]) if strategy else 0.0,
                status="success",
            )
        except Exception as exc:
            logger.error(f"RecoveryAgent failed: {exc}")
            return AgentResult(
                task_id=task.task_id,
                agent_name=self.name,
                status="failed",
                error_message=str(exc),
            )
