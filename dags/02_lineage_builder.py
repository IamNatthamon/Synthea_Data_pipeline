"""
Phase 11 — Lineage Builder DAG
Fetches lineage from Marquez and persists it to pipeline.graph_nodes/graph_edges.
Runs on a 30-minute schedule (independent of the main self-healing pipeline).
"""
from datetime import datetime, timedelta

from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import dag, task


@dag(
    dag_id="lineage_builder",
    description="Fetch Marquez lineage events and persist knowledge graph",
    schedule="*/30 * * * *",
    start_date=datetime(2026, 6, 1),
    catchup=False,
    tags=["lineage", "knowledge-graph", "phase-11"],
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
)
def lineage_builder_dag():

    @task
    def build_and_persist_graph() -> dict:
        from spark.knowledge_graph.builder import run_builder
        hook = PostgresHook(postgres_conn_id="postgres_pipeline")
        return run_builder(hook)

    @task
    def log_result(result: dict) -> None:
        import logging
        logger = logging.getLogger(__name__)
        logger.info(f"Lineage graph updated: {result}")

    result = build_and_persist_graph()
    log_result(result)


lineage_builder_dag()
