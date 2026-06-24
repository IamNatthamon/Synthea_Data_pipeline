"""
RCA Agent — root cause analysis combining deterministic engine + LLM explanation.
Returns both structured evidence dict and human-readable text.
"""
import logging

from spark.agents.base_agent import BaseAgent
from spark.agents.models import AgentTask, AgentResult

logger = logging.getLogger(__name__)


class RCAAgent(BaseAgent):
    name = "rca"

    def run(self, task: AgentTask) -> AgentResult:
        batch_id = task.inputs.get("batch_id", "")
        dag_run_id = task.inputs.get("dag_run_id", "")
        question = task.inputs.get("question", "root cause analysis")

        try:
            from spark.healing.root_cause_engine import analyze
            rca = analyze(batch_id, dag_run_id)

            rag_context = self._augment_with_rag(question, content_type="incident")

            try:
                from spark.ai.bug_investigator import investigate
                explanation = investigate(question, dag_run_id=dag_run_id or None)
            except Exception as exc:
                explanation = f"LLM explanation unavailable: {exc}"

            return AgentResult(
                task_id=task.task_id,
                agent_name=self.name,
                outputs={
                    "root_cause": rca["root_cause"],
                    "error_type": rca["error_type"],
                    "primary_table": rca.get("primary_table"),
                    "confidence_score": rca["confidence_score"],
                    "evidence": rca["evidence"],
                    "explanation": explanation,
                    "rag_context": rag_context,
                },
                evidence=[rca],
                confidence=float(rca["confidence_score"]),
                status="success",
            )
        except Exception as exc:
            logger.error(f"RCAAgent failed: {exc}")
            return AgentResult(
                task_id=task.task_id,
                agent_name=self.name,
                status="failed",
                error_message=str(exc),
            )
