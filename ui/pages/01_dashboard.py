import streamlit as st
import plotly.express as px
import pandas as pd
import sys
import os

sys.path.insert(0, "/app")
from db import query

st.set_page_config(page_title="Dashboard", layout="wide")
st.title("Platform Dashboard")

# Health KPIs
health_rows = query("""
    SELECT health_score, health_label, dq_score, drift_score, run_timestamp
    FROM pipeline.pipeline_health
    ORDER BY run_timestamp DESC LIMIT 1
""")

if health_rows:
    h = health_rows[0]
    col1, col2, col3, col4 = st.columns(4)
    col1.metric("Health Score", f"{h['health_score']:.1f}" if h['health_score'] else "N/A", delta=None)
    col2.metric("Status", h['health_label'] or "UNKNOWN")
    col3.metric("DQ Score", f"{h['dq_score']:.1f}" if h['dq_score'] else "N/A")
    col4.metric("Drift Score", f"{h['drift_score']:.1f}" if h['drift_score'] else "N/A")
else:
    st.warning("No health data available. Run the Spark pipeline first.")

st.divider()

# Recent incidents
incident_rows = query("""
    SELECT incident_id::text, batch_id, error_type, severity, outcome,
           verification_result, created_at
    FROM pipeline.incidents
    ORDER BY created_at DESC LIMIT 10
""")

col_a, col_b = st.columns(2)

with col_a:
    st.subheader("Recent Incidents")
    if incident_rows:
        df = pd.DataFrame(incident_rows)
        st.dataframe(df[["batch_id", "error_type", "severity", "outcome", "verification_result"]], use_container_width=True)
    else:
        st.info("No incidents recorded yet.")

# Recent pipeline runs
run_rows = query("""
    SELECT batch_id, status, total_rows, quarantined_rows,
           ROUND(quarantine_rate::numeric * 100, 2) AS quarantine_pct, created_at
    FROM pipeline.runs
    ORDER BY created_at DESC LIMIT 10
""")

with col_b:
    st.subheader("Recent Pipeline Runs")
    if run_rows:
        df_runs = pd.DataFrame(run_rows)
        st.dataframe(df_runs, use_container_width=True)
    else:
        st.info("No pipeline runs found.")

# Health over time chart
health_history = query("""
    SELECT run_timestamp, health_score, dq_score, drift_score
    FROM pipeline.pipeline_health
    ORDER BY run_timestamp DESC LIMIT 30
""")

if len(health_history) > 1:
    st.subheader("Health Score Over Time")
    df_h = pd.DataFrame(health_history)
    fig = px.line(df_h, x="run_timestamp", y=["health_score", "dq_score", "drift_score"],
                  labels={"value": "Score", "run_timestamp": "Time"})
    st.plotly_chart(fig, use_container_width=True)
