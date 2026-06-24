"""
Planner Agent — task decomposition and agent coordination.
Uses existing intent_detector.detect_intent() for routing.
Rule-based decomposition — no LLM calls in this layer.
"""
import logging

from spark.agents.base_agent import BaseAgent
from spark.agents.models import AgentTask, AgentResult

logger = logging.getLogger(__name__)


class PlannerAgent(BaseAgent):
    name = "planner"

    def run(self, task: AgentTask) -> AgentResult:
        question = task.inputs.get("question", "")
        context = task.inputs.get("context", "")
        task_type = task.task_type

        if task_type == "FULL_HEALING":
            return self._run_full_healing_cycle(task)

        # Default: EXPLAIN mode — detect intent and route to appropriate agent
        return self._run_explain(task, question, context)

    def _run_explain(self, task: AgentTask, question: str, context: str) -> AgentResult:
        try:
            from spark.ai.intent_detector import detect_intent
            intent = detect_intent(question)
        except Exception:
            intent = "PLATFORM"

        sub_agent_map = {
            "DATA": "sql",
            "PLATFORM": "health",
            "DIAGNOSTIC": "rca",
        }
        sub_agent_name = sub_agent_map.get(intent, "health")

        sub_task = AgentTask(
            task_type=intent,
            inputs={"question": question, "context": context},
            parent_task_id=task.task_id,
        )

        result = self._run_agent(sub_agent_name, sub_task)

        answer = (
            result.outputs.get("answer")
            or result.outputs.get("explanation")
            or result.outputs.get("summary")
            or str(result.outputs)
        )

        return AgentResult(
            task_id=task.task_id,
            agent_name=self.name,
            outputs={
                "answer": answer,
                "intent": intent,
                "sub_agent": sub_agent_name,
                "sub_result": result.outputs,
            },
            evidence=result.evidence,
            confidence=result.confidence,
            status=result.status,
        )

    def _run_full_healing_cycle(self, task: AgentTask) -> AgentResult:
        """HealthAgent → RCAAgent → ImpactAgent → RecoveryAgent in sequence."""
        batch_id = task.inputs.get("batch_id", "")
        dag_run_id = task.inputs.get("dag_run_id", "")
        steps = []

        # Step 1: Health check
        health_result = self._run_agent("health", AgentTask(
            task_type="HEALTH",
            inputs={},
            parent_task_id=task.task_id,
        ))
        steps.append({"agent": "health", "outputs": health_result.outputs})

        # Step 2: Root cause
        rca_result = self._run_agent("rca", AgentTask(
            task_type="RCA",
            inputs={"batch_id": batch_id, "dag_run_id": dag_run_id, "question": "root cause"},
            parent_task_id=task.task_id,
        ))
        steps.append({"agent": "rca", "outputs": rca_result.outputs})

        # Step 3: Impact analysis
        primary_table = rca_result.outputs.get("primary_table", "")
        if primary_table:
            impact_result = self._run_agent("impact", AgentTask(
                task_type="IMPACT",
                inputs={"table_name": primary_table},
                parent_task_id=task.task_id,
            ))
            steps.append({"agent": "impact", "outputs": impact_result.outputs})

        # Step 4: Recovery strategy lookup
        error_type = rca_result.outputs.get("error_type", "")
        recovery_result = self._run_agent("recovery", AgentTask(
            task_type="RECOVERY",
            inputs={"batch_id": batch_id, "dag_run_id": dag_run_id, "error_type": error_type, "execute": False},
            parent_task_id=task.task_id,
        ))
        steps.append({"agent": "recovery", "outputs": recovery_result.outputs})

        overall_confidence = sum(
            r.get("outputs", {}).get("confidence_score", 0.5)
            for r in steps if isinstance(r.get("outputs"), dict)
        ) / max(len(steps), 1)

        return AgentResult(
            task_id=task.task_id,
            agent_name=self.name,
            outputs={
                "healing_cycle": steps,
                "health_score": health_result.outputs.get("health_score"),
                "root_cause": rca_result.outputs.get("root_cause"),
                "strategy": recovery_result.outputs.get("strategy"),
            },
            confidence=overall_confidence,
            status="success",
        )

    def _run_agent(self, agent_name: str, sub_task: AgentTask) -> AgentResult:
        from spark.agents.registry import get_agent
        agent = get_agent(agent_name)
        try:
            return agent.run(sub_task)
        except Exception as exc:
            logger.error(f"Sub-agent {agent_name} failed: {exc}")
            from spark.agents.models import AgentResult
            return AgentResult(
                task_id=sub_task.task_id,
                agent_name=agent_name,
                status="failed",
                error_message=str(exc),
            )
