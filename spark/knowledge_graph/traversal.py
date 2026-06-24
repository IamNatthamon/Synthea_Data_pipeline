"""
Graph traversal for lineage analysis and impact assessment.
Reads from pipeline.graph_nodes and pipeline.graph_edges — no Marquez dependency at runtime.
Requires: networkx (add to requirements.txt)
"""
import logging

import psycopg2.extras

logger = logging.getLogger(__name__)

try:
    import networkx as nx
    _HAS_NETWORKX = True
except ImportError:
    _HAS_NETWORKX = False
    logger.warning("networkx not installed — graph traversal will return empty results")


def load_graph_from_db(conn) -> "nx.DiGraph":
    """Reconstruct a NetworkX DiGraph from pipeline.graph_nodes and pipeline.graph_edges."""
    if not _HAS_NETWORKX:
        return None

    G = nx.DiGraph()

    with conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
        cur.execute("SELECT node_id, node_type, label, properties FROM pipeline.graph_nodes")
        for row in cur.fetchall():
            G.add_node(
                row["node_id"],
                node_type=row["node_type"],
                label=row["label"],
                properties=row["properties"] or {},
            )

    with conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
        cur.execute("SELECT source_id, target_id, relationship, properties FROM pipeline.graph_edges")
        for row in cur.fetchall():
            G.add_edge(
                row["source_id"],
                row["target_id"],
                relationship=row["relationship"],
                properties=row["properties"] or {},
            )

    logger.info(f"Graph loaded: {G.number_of_nodes()} nodes, {G.number_of_edges()} edges")
    return G


def _normalize_node_id(table_name: str) -> str:
    """Accept either 'synthea.patients' or 'table:synthea.patients' form."""
    for prefix in ("table:", "dataset:", "mart:", "job:"):
        if table_name.startswith(prefix):
            return table_name
    return f"table:{table_name}"


def get_downstream_impact(table_name: str, graph) -> list[dict]:
    """
    BFS from table_name node following outgoing PRODUCES/DERIVED_FROM edges.
    Returns list of {node_id, node_type, label, depth} for all downstream nodes.
    """
    if graph is None or not _HAS_NETWORKX:
        return []

    start = _normalize_node_id(table_name)
    if start not in graph:
        # Try fuzzy match
        for node in graph.nodes:
            if table_name in node:
                start = node
                break
        else:
            return []

    downstream = []
    queue = [(start, 0)]
    visited = {start}

    while queue:
        node_id, depth = queue.pop(0)
        for neighbor in graph.successors(node_id):
            if neighbor in visited:
                continue
            edge_data = graph.edges[node_id, neighbor]
            if edge_data.get("relationship") in ("PRODUCES", "DERIVED_FROM", "DEPENDS_ON"):
                visited.add(neighbor)
                node_data = graph.nodes[neighbor]
                downstream.append({
                    "node_id": neighbor,
                    "node_type": node_data.get("node_type", "unknown"),
                    "label": node_data.get("label", neighbor),
                    "depth": depth + 1,
                    "severity": "HIGH" if node_data.get("node_type") == "mart" else "MEDIUM",
                })
                queue.append((neighbor, depth + 1))

    return downstream


def get_upstream_lineage(table_name: str, graph, max_depth: int = 5) -> list[dict]:
    """
    Reverse BFS from table_name following incoming edges.
    Returns list of {node_id, node_type, label, depth} for upstream dependencies.
    """
    if graph is None or not _HAS_NETWORKX:
        return []

    start = _normalize_node_id(table_name)
    if start not in graph:
        for node in graph.nodes:
            if table_name in node:
                start = node
                break
        else:
            return []

    upstream = []
    queue = [(start, 0)]
    visited = {start}

    while queue:
        node_id, depth = queue.pop(0)
        if depth >= max_depth:
            continue
        for predecessor in graph.predecessors(node_id):
            if predecessor in visited:
                continue
            visited.add(predecessor)
            node_data = graph.nodes[predecessor]
            upstream.append({
                "node_id": predecessor,
                "node_type": node_data.get("node_type", "unknown"),
                "label": node_data.get("label", predecessor),
                "depth": depth + 1,
            })
            queue.append((predecessor, depth + 1))

    return upstream


def get_all_nodes_and_edges(conn) -> tuple[list[dict], list[dict]]:
    """Return raw nodes and edges for UI rendering (Streamlit lineage page)."""
    with conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
        cur.execute("SELECT node_id, node_type, label FROM pipeline.graph_nodes")
        nodes = [dict(r) for r in cur.fetchall()]

    with conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
        cur.execute("SELECT source_id, target_id, relationship FROM pipeline.graph_edges")
        edges = [dict(r) for r in cur.fetchall()]

    return nodes, edges
