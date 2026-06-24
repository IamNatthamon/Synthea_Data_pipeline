import sys
import streamlit as st
import streamlit.components.v1 as components

sys.path.insert(0, "/app")
from db import query

st.set_page_config(page_title="Lineage Explorer", layout="wide")
st.title("Knowledge Explorer")
st.caption("Knowledge graph from Marquez lineage events + static schema topology.")

nodes = query("SELECT node_id, node_type, label FROM pipeline.graph_nodes")
edges = query("SELECT source_id, target_id, relationship FROM pipeline.graph_edges")

if not nodes:
    st.info("No lineage graph data yet. The lineage_builder DAG runs every 30 minutes.")
    st.stop()

col1, col2, col3 = st.columns(3)
col1.metric("Nodes", len(nodes))
col2.metric("Edges", len(edges))
col3.metric("Node Types", len({n["node_type"] for n in nodes}))

st.divider()

try:
    from pyvis.network import Network

    TYPE_COLORS = {
        "dataset": "#3498db",
        "table": "#2ecc71",
        "mart": "#9b59b6",
        "job": "#e67e22",
        "pipeline": "#1abc9c",
    }

    net = Network(height="600px", width="100%", directed=True, bgcolor="#1a1a2e", font_color="white")
    net.set_options("""
    {
      "physics": {"enabled": true, "stabilization": {"iterations": 100}},
      "edges": {"arrows": {"to": {"enabled": true}}, "color": {"color": "#888"}},
      "nodes": {"shape": "dot", "size": 16}
    }
    """)

    for node in nodes:
        color = TYPE_COLORS.get(node["node_type"], "#95a5a6")
        net.add_node(node["node_id"], label=node["label"], color=color,
                     title=f"{node['node_type']}: {node['node_id']}")

    for edge in edges:
        net.add_edge(edge["source_id"], edge["target_id"], title=edge["relationship"])

    html = net.generate_html()
    components.html(html, height=620, scrolling=True)

except ImportError:
    st.warning("PyVis not installed. Showing table view instead.")
    import pandas as pd
    col_a, col_b = st.columns(2)
    with col_a:
        st.subheader("Nodes")
        st.dataframe(pd.DataFrame(nodes), use_container_width=True)
    with col_b:
        st.subheader("Edges")
        st.dataframe(pd.DataFrame(edges), use_container_width=True)

# Table-level filter for impact analysis
st.divider()
st.subheader("Impact Analysis")
table_names = [n["label"] for n in nodes if n["node_type"] in ("table", "dataset")]
if table_names:
    selected = st.selectbox("Select a table to see downstream impact", sorted(set(table_names)))
    if selected:
        downstream = query("""
            WITH RECURSIVE downstream AS (
                SELECT target_id, relationship, 1 AS depth
                FROM pipeline.graph_edges e
                JOIN pipeline.graph_nodes n ON n.node_id = e.source_id
                WHERE n.label = %s
                UNION ALL
                SELECT e2.target_id, e2.relationship, ds.depth + 1
                FROM pipeline.graph_edges e2
                JOIN downstream ds ON ds.target_id = e2.source_id
                WHERE ds.depth < 5
            )
            SELECT DISTINCT d.target_id, n.node_type, n.label, d.depth, d.relationship
            FROM downstream d
            JOIN pipeline.graph_nodes n ON n.node_id = d.target_id
            ORDER BY d.depth
        """, (selected,))

        if downstream:
            import pandas as pd
            st.dataframe(pd.DataFrame(downstream), use_container_width=True)
        else:
            st.info(f"No downstream dependencies found for {selected}")
