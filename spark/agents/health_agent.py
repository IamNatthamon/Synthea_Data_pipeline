"""
Health Agent — analyzes pipeline health scores and monitoring metrics.
Wraps monitoring/summary_report.build_summary_report() and monitoring/pipeline_health.
Falls back to direct PostgreSQL query when Spark is not available.
"""
import logging
import psycopg2.extras

from spark.agents.base_agent import BaseAgent
from spark.agents.models import AgentTask, AgentResult

logger = logging.getLogger(__name__)


class HealthAgent(BaseAgent):
    name = "health"

    def run(self, task: AgentTask) -> AgentResult:
        try:
            health = self._fetch_health()
            return AgentResult(
                task_id=task.task_id,
                agent_name=self.name,
                outputs={
                    "health_score": health.get("health_score"),
                    "health_label": health.get("health_label"),
                    "dq_score": health.get("dq_score"),
                    "drift_score": health.get("drift_score"),
                    "summary": health,
                },
                evidence=[health],
                confidence=0.95,
                status="success",
            )
        except Exception as exc:
            logger.error(f"HealthAgent failed: {exc}")
            return AgentResult(
                task_id=task.task_id,
                agent_name=self.name,
                status="failed",
                error_message=str(exc),
            )

    def _fetch_health(self) -> dict:
        from spark.ai.db_pool import ReadonlyConnection
        with ReadonlyConnection() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
                cur.execute("""
                    SELECT health_score, health_label, dq_score, drift_score,
                           total_rules, passed_rules, run_timestamp
                    FROM pipeline.pipeline_health
                    ORDER BY run_timestamp DESC
                    LIMIT 1
                """)
                row = cur.fetchone()
                if row:
                    return dict(row)
                return {"health_score": None, "health_label": "UNKNOWN", "dq_score": None, "drift_score": None}
