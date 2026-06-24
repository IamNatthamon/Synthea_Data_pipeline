from abc import ABC, abstractmethod

from spark.agents.models import AgentTask, AgentResult


class BaseAgent(ABC):
    name: str = "base"

    def _augment_with_rag(self, query: str, content_type: str | None = None, top_k: int = 3) -> str:
        """Return RAG context string for augmenting prompts. Never raises."""
        try:
            from spark.rag.retriever import retrieve_similar
            results = retrieve_similar(query, content_type=content_type, top_k=top_k)
            if not results:
                return ""
            return "\n".join(f"[{r['content_type']}] {r['content_text'][:200]}" for r in results)
        except Exception:
            return ""

    @abstractmethod
    def run(self, task: AgentTask) -> AgentResult:
        ...
