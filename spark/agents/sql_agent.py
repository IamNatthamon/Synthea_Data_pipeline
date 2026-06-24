"""
SQL Agent — text-to-SQL with validation and safe execution.
Wraps the existing copilot._handle_data_question() pipeline.
"""
import logging

from spark.agents.base_agent import BaseAgent
from spark.agents.models import AgentTask, AgentResult

logger = logging.getLogger(__name__)


class SQLAgent(BaseAgent):
    name = "sql"

    def run(self, task: AgentTask) -> AgentResult:
        question = task.inputs.get("question", "")
        if not question:
            return AgentResult(
                task_id=task.task_id,
                agent_name=self.name,
                status="failed",
                error_message="question required in inputs",
            )

        try:
            from spark.ai.copilot import _handle_data_question
            answer, meta = _handle_data_question(question)
            return AgentResult(
                task_id=task.task_id,
                agent_name=self.name,
                outputs={
                    "answer": answer,
                    "sql": meta.get("final_sql", ""),
                    "columns": meta.get("columns", []),
                    "rows": meta.get("rows", []),
                    "intent": "DATA",
                },
                evidence=[meta],
                confidence=0.85,
                status="success",
            )
        except Exception as exc:
            logger.error(f"SQLAgent failed: {exc}")
            return AgentResult(
                task_id=task.task_id,
                agent_name=self.name,
                status="failed",
                error_message=str(exc),
            )
