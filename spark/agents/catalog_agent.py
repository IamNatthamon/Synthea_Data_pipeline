"""
Catalog Agent — dataset discovery, column metadata, glossary lookup.
Stub in Phase 9; fully implemented in Phase 12 when catalog.* tables exist.
"""
import logging

from spark.agents.base_agent import BaseAgent
from spark.agents.models import AgentTask, AgentResult

logger = logging.getLogger(__name__)


class CatalogAgent(BaseAgent):
    name = "catalog"

    def run(self, task: AgentTask) -> AgentResult:
        query = task.inputs.get("query", "")
        action = task.inputs.get("action", "search")  # search | lookup | glossary

        try:
            from spark.catalog.dataset_registry import list_datasets, get_dataset
            from spark.catalog.glossary import lookup_term

            if action == "lookup" and query:
                dataset = get_dataset(query)
                return AgentResult(
                    task_id=task.task_id,
                    agent_name=self.name,
                    outputs={"dataset": dataset, "action": "lookup"},
                    confidence=0.90,
                    status="success" if dataset else "partial",
                )
            elif action == "glossary" and query:
                term = lookup_term(query)
                return AgentResult(
                    task_id=task.task_id,
                    agent_name=self.name,
                    outputs={"term": term, "action": "glossary"},
                    confidence=0.85,
                    status="success" if term else "partial",
                )
            else:
                datasets = list_datasets(search=query)
                return AgentResult(
                    task_id=task.task_id,
                    agent_name=self.name,
                    outputs={"datasets": datasets, "count": len(datasets), "action": "search"},
                    confidence=0.80,
                    status="success",
                )
        except ImportError:
            # Phase 12 not yet deployed — return stub
            return AgentResult(
                task_id=task.task_id,
                agent_name=self.name,
                outputs={"message": "Catalog not yet available (Phase 12 pending)", "action": action},
                confidence=0.0,
                status="partial",
            )
        except Exception as exc:
            logger.error(f"CatalogAgent failed: {exc}")
            return AgentResult(
                task_id=task.task_id,
                agent_name=self.name,
                status="failed",
                error_message=str(exc),
            )
