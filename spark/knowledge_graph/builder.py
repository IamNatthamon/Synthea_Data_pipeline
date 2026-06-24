"""
Build and persist the lineage knowledge graph.

Sources (in priority order):
1. Marquez REST API at http://marquez:5000/api/v1 — jobs and datasets from OpenLineage events
2. Static topology from spark/ai/schema_loader.TABLE_SCHEMAS — tables not tracked by Marquez
3. Fallback: minimal graph from hardcoded synthea table relationships

The graph is stored in pipeline.graph_nodes and pipeline.graph_edges.
traversal.py reads from these tables at runtime — no Marquez dependency at query time.
"""
import json
import logging
import os

import requests
import psycopg2.extras

logger = logging.getLogger(__name__)

MARQUEZ_URL = os.getenv("MARQUEZ_URL", "http://marquez:5000/api/v1")
NAMESPACE = "self_healing_synthea"

# Static table → mart relationships not captured by Marquez
_STATIC_DERIVED_FROM = {
    "mart:patient_summary": ["table:synthea.patients", "table:synthea.encounters"],
    "mart:condition_summary": ["table:synthea.conditions", "table:synthea.patients"],
    "mart:cost_summary": ["table:synthea.encounters", "table:synthea.medications"],
}

_SYNTHEA_TABLES = [
    "synthea.patients",
    "synthea.conditions",
    "synthea.encounters",
    "synthea.medications",
    "synthea.observations",
]

_MART_TABLES = [
    "patient_summary",
    "condition_summary",
    "cost_summary",
]


def _fetch_marquez_jobs() -> list[dict]:
    try:
        resp = requests.get(
            f"{MARQUEZ_URL}/namespaces/{NAMESPACE}/jobs",
            timeout=10,
        )
        resp.raise_for_status()
        return resp.json().get("jobs", [])
    except Exception as exc:
        logger.warning(f"Marquez jobs fetch failed: {exc}")
        return []


def _fetch_marquez_datasets() -> list[dict]:
    try:
        resp = requests.get(
            f"{MARQUEZ_URL}/namespaces/{NAMESPACE}/datasets",
            timeout=10,
        )
        resp.raise_for_status()
        return resp.json().get("datasets", [])
    except Exception as exc:
        logger.warning(f"Marquez datasets fetch failed: {exc}")
        return []


def build_graph_from_marquez(jobs: list[dict], datasets: list[dict]) -> tuple[list[dict], list[dict]]:
    """Return (nodes, edges) derived from Marquez job/dataset data."""
    nodes: dict[str, dict] = {}
    edges: list[dict] = []

    for job in jobs:
        node_id = f"job:{job.get('name', '')}"
        nodes[node_id] = {
            "node_id": node_id,
            "node_type": "job",
            "label": job.get("name", ""),
            "properties": {"namespace": NAMESPACE, "description": job.get("description", "")},
        }
        for inp in job.get("inputs", []):
            ds_id = f"dataset:{inp.get('namespace', '')}.{inp.get('name', '')}"
            if ds_id not in nodes:
                nodes[ds_id] = {
                    "node_id": ds_id,
                    "node_type": "dataset",
                    "label": inp.get("name", ""),
                    "properties": {"namespace": inp.get("namespace", "")},
                }
            edges.append({
                "source_id": ds_id,
                "target_id": node_id,
                "relationship": "CONSUMES",
                "properties": {},
            })
        for out in job.get("outputs", []):
            ds_id = f"dataset:{out.get('namespace', '')}.{out.get('name', '')}"
            if ds_id not in nodes:
                nodes[ds_id] = {
                    "node_id": ds_id,
                    "node_type": "dataset",
                    "label": out.get("name", ""),
                    "properties": {"namespace": out.get("namespace", "")},
                }
            edges.append({
                "source_id": node_id,
                "target_id": ds_id,
                "relationship": "PRODUCES",
                "properties": {},
            })

    for ds in datasets:
        node_id = f"dataset:{ds.get('namespace', '')}.{ds.get('name', '')}"
        if node_id not in nodes:
            nodes[node_id] = {
                "node_id": node_id,
                "node_type": "dataset",
                "label": ds.get("name", ""),
                "properties": {"namespace": ds.get("namespace", "")},
            }

    return list(nodes.values()), edges


def _add_static_nodes_and_edges(nodes: list[dict], edges: list[dict]) -> tuple[list[dict], list[dict]]:
    """Add table/mart nodes from static schema knowledge."""
    existing_ids = {n["node_id"] for n in nodes}

    for t in _SYNTHEA_TABLES:
        nid = f"table:{t}"
        if nid not in existing_ids:
            nodes.append({"node_id": nid, "node_type": "table", "label": t, "properties": {}})
            existing_ids.add(nid)

    for m in _MART_TABLES:
        nid = f"mart:{m}"
        if nid not in existing_ids:
            nodes.append({"node_id": nid, "node_type": "mart", "label": m, "properties": {}})
            existing_ids.add(nid)

    existing_edge_keys = {(e["source_id"], e["target_id"], e["relationship"]) for e in edges}

    for mart_id, source_ids in _STATIC_DERIVED_FROM.items():
        if mart_id not in existing_ids:
            nodes.append({"node_id": mart_id, "node_type": "mart", "label": mart_id.split(":")[-1], "properties": {}})
            existing_ids.add(mart_id)
        for src_id in source_ids:
            if src_id not in existing_ids:
                label = src_id.split(":")[-1]
                nodes.append({"node_id": src_id, "node_type": "table", "label": label, "properties": {}})
                existing_ids.add(src_id)
            key = (src_id, mart_id, "DERIVED_FROM")
            if key not in existing_edge_keys:
                edges.append({"source_id": src_id, "target_id": mart_id, "relationship": "DERIVED_FROM", "properties": {}})
                existing_edge_keys.add(key)

    return nodes, edges


def persist_graph(nodes: list[dict], edges: list[dict], hook) -> dict:
    """Upsert nodes and edges into pipeline.graph_nodes and pipeline.graph_edges."""
    node_count = 0
    edge_count = 0

    for node in nodes:
        hook.run(
            """
            INSERT INTO pipeline.graph_nodes (node_id, node_type, label, properties)
            VALUES (%s, %s, %s, %s::jsonb)
            ON CONFLICT (node_id) DO UPDATE SET
                node_type  = EXCLUDED.node_type,
                label      = EXCLUDED.label,
                properties = EXCLUDED.properties
            """,
            parameters=(
                node["node_id"],
                node["node_type"],
                node["label"],
                json.dumps(node.get("properties", {})),
            ),
        )
        node_count += 1

    for edge in edges:
        try:
            hook.run(
                """
                INSERT INTO pipeline.graph_edges (source_id, target_id, relationship, properties)
                VALUES (%s, %s, %s, %s::jsonb)
                ON CONFLICT (source_id, target_id, relationship) DO NOTHING
                """,
                parameters=(
                    edge["source_id"],
                    edge["target_id"],
                    edge["relationship"],
                    json.dumps(edge.get("properties", {})),
                ),
            )
            edge_count += 1
        except Exception as exc:
            logger.debug(f"Edge insert skipped: {exc}")

    logger.info(f"Graph persisted: {node_count} nodes, {edge_count} edges")
    return {"nodes": node_count, "edges": edge_count}


def run_builder(hook) -> dict:
    """Full build cycle: fetch Marquez → build graph → add statics → persist."""
    jobs = _fetch_marquez_jobs()
    datasets = _fetch_marquez_datasets()
    nodes, edges = build_graph_from_marquez(jobs, datasets)
    nodes, edges = _add_static_nodes_and_edges(nodes, edges)
    result = persist_graph(nodes, edges, hook)
    logger.info(f"Builder complete: {result}")
    return result
