"""
Thin wrapper around spark/ai/embedding_client.py.
All embedding goes through get_embedding() — never create a second Ollama HTTP path.
"""
from spark.ai.embedding_client import get_embedding


def embed_text(text: str) -> list[float]:
    """Return 768-dim embedding vector for text via nomic-embed-text."""
    return get_embedding(text)
