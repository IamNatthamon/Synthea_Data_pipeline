"""
Impact Agent — estimates downstream blast radius of a data issue.
Uses knowledge_graph/traversal.py to find affected datasets and marts.
"""
import logging

from spark.agents.base_agent import BaseAgent
from spark.agents.models import AgentTask, AgentResult

logger = logging.getLogger(__name__)


class ImpactAgent(BaseAgent):
    name = "impact"

    def run(self, task: AgentTask) -> AgentResult:
        table_name = task.inputs.get("table_name", "")
        if not table_name:
            return AgentResult(
                task_id=task.task_id,
                agent_name=self.name,
                status="failed",
                error_message="table_name required in inputs",
            )

        try:
            from spark.ai.db_pool import ReadonlyConnection
            from spark.knowledge_graph.traversal import load_graph_from_db, get_downstream_impact

            with ReadonlyConnection() as conn:
                graph = load_graph_from_db(conn)

            downstream = get_downstream_impact(table_name, graph)
            high_impact = [d for d in downstream if d.get("severity") == "HIGH"]

            return AgentResult(
                task_id=task.task_id,
                agent_name=self.name,
                outputs={
                    "table_name": table_name,
                    "downstream_nodes": downstream,
                    "high_impact_count": len(high_impact),
                    "affected_marts": [d["label"] for d in downstream if d.get("node_type") == "mart"],
                },
                evidence=downstream,
                confidence=0.80,
                status="success",
            )
        except Exception as exc:
            logger.error(f"ImpactAgent failed: {exc}")
            return AgentResult(
                task_id=task.task_id,
                agent_name=self.name,
                status="failed",
                error_message=str(exc),
            )
