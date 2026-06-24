import os

import requests

from .retry_utils import retry_on_connection_error


OLLAMA_URL     = f"http://{os.getenv('OLLAMA_HOST', 'localhost')}:11434/api/embed"
EMBED_MODEL    = "nomic-embed-text"
OLLAMA_TIMEOUT = 60

SESSION = requests.Session()


# คืน embedding vector (list of float, 768 dims) สำหรับ text ที่ให้มา
# retry อัตโนมัติถ้า connection error/timeout
@retry_on_connection_error(max_attempts=2, base_delay=1.0)
def get_embedding(text: str) -> list[float]:
    response = SESSION.post(
        OLLAMA_URL,
        json={
            "model": EMBED_MODEL,
            "input": text,
        },
        timeout=OLLAMA_TIMEOUT,
    )
    response.raise_for_status()

    result = response.json()
    return result["embeddings"][0]