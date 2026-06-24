"""
CLI entrypoint to reindex all 7 RAG sources.
Run: python -m spark.rag.reindexer

Safe to run multiple times — all upserts use ON CONFLICT DO UPDATE.
"""
import logging
import sys

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s — %(message)s")
logger = logging.getLogger(__name__)


def run_all() -> dict:
    from spark.rag.indexer import (
        index_documentation,
        index_metadata,
        index_incidents,
        index_recovery,
        index_runbooks,
        index_schema,
        index_business,
    )

    results = {}

    steps = [
        ("documentation", index_documentation),
        ("metadata", index_metadata),
        ("schema", index_schema),
        ("business", index_business),
        ("runbooks", index_runbooks),
        ("recovery", index_recovery),
        ("incidents", index_incidents),
    ]

    for name, fn in steps:
        try:
            count = fn()
            results[name] = {"status": "ok", "count": count}
            logger.info(f"[{name}] indexed {count} entries")
        except Exception as exc:
            logger.error(f"[{name}] failed: {exc}")
            results[name] = {"status": "error", "error": str(exc)}

    return results


if __name__ == "__main__":
    results = run_all()
    total = sum(v.get("count", 0) for v in results.values())
    errors = [k for k, v in results.items() if v["status"] == "error"]
    logger.info(f"Reindex complete: {total} total entries, errors={errors or 'none'}")
    sys.exit(1 if errors else 0)
