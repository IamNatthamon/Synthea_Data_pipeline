import json
import sys
import pandas as pd
import streamlit as st

sys.path.insert(0, "/app")
from db import query

st.set_page_config(page_title="Incident Center", layout="wide")
st.title("Incident Center")

# Filters
col_f1, col_f2 = st.columns(2)
with col_f1:
    outcome_filter = st.selectbox("Filter by outcome", ["ALL", "SUCCESS", "PARTIAL", "FAILED", "PENDING"])
with col_f2:
    severity_filter = st.selectbox("Filter by severity", ["ALL", "CRITICAL", "HIGH", "MEDIUM", "LOW"])

where_clauses = []
params = []
if outcome_filter != "ALL":
    where_clauses.append("outcome = %s")
    params.append(outcome_filter)
if severity_filter != "ALL":
    where_clauses.append("severity = %s")
    params.append(severity_filter)

where_sql = "WHERE " + " AND ".join(where_clauses) if where_clauses else ""

incidents = query(f"""
    SELECT incident_id::text, batch_id, table_name, error_type, severity,
           outcome, verification_result, confidence_score, strategy_applied,
           root_cause, evidence, created_at, resolved_at
    FROM pipeline.incidents
    {where_sql}
    ORDER BY created_at DESC LIMIT 50
""", tuple(params))

if not incidents:
    st.info("No incidents found.")
    st.stop()

# Summary metrics
col1, col2, col3, col4 = st.columns(4)
col1.metric("Total", len(incidents))
col2.metric("SUCCESS", sum(1 for i in incidents if i["outcome"] == "SUCCESS"))
col3.metric("FAILED", sum(1 for i in incidents if i["outcome"] == "FAILED"))
col4.metric("PENDING", sum(1 for i in incidents if i["outcome"] == "PENDING"))

st.divider()

# Incident table (without heavy columns)
df = pd.DataFrame([{k: v for k, v in i.items() if k not in ("root_cause", "evidence")} for i in incidents])
selected_idx = st.dataframe(df, use_container_width=True, on_select="rerun", selection_mode="single-row")

# Detail panel for selected row
if selected_idx and selected_idx.selection.rows:
    idx = selected_idx.selection.rows[0]
    incident = incidents[idx]
    st.subheader(f"Incident Detail — {incident['incident_id'][:8]}...")

    col_d1, col_d2 = st.columns(2)
    with col_d1:
        st.markdown(f"**Root Cause:** {incident['root_cause'] or 'N/A'}")
        st.markdown(f"**Strategy Applied:** {incident['strategy_applied'] or 'N/A'}")
        st.markdown(f"**Confidence:** {incident['confidence_score']}")
    with col_d2:
        st.markdown(f"**Created:** {incident['created_at']}")
        st.markdown(f"**Resolved:** {incident['resolved_at'] or 'Pending'}")

    if incident.get("evidence"):
        st.subheader("Evidence")
        evidence = incident["evidence"] if isinstance(incident["evidence"], dict) else json.loads(incident["evidence"])
        st.json(evidence)

    # Actions taken
    actions = query("""
        SELECT action_type, status, action_detail, executed_at
        FROM pipeline.incident_actions
        WHERE incident_id = %s::uuid
        ORDER BY created_at
    """, (incident["incident_id"],))
    if actions:
        st.subheader("Actions Taken")
        st.dataframe(pd.DataFrame(actions), use_container_width=True)
