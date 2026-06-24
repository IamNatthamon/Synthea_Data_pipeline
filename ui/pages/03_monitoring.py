import sys
import pandas as pd
import plotly.express as px
import streamlit as st

sys.path.insert(0, "/app")
from db import query

st.set_page_config(page_title="Monitoring", layout="wide")
st.title("Data Quality Monitoring")

# Quarantine rate by table (latest run)
qual_rows = query("""
    SELECT table_name, status,
           ROUND(quarantine_rate::numeric * 100, 2) AS quarantine_pct,
           total_rows, quarantined_rows
    FROM pipeline.quality
    WHERE batch_id = (SELECT batch_id FROM pipeline.runs ORDER BY created_at DESC LIMIT 1)
    ORDER BY quarantine_pct DESC
""")

col1, col2 = st.columns(2)

with col1:
    st.subheader("Quarantine Rate by Table (Latest Batch)")
    if qual_rows:
        df = pd.DataFrame(qual_rows)
        fig = px.bar(df, x="table_name", y="quarantine_pct",
                     color="status", title="% Records Quarantined",
                     labels={"quarantine_pct": "Quarantine %", "table_name": "Table"})
        st.plotly_chart(fig, use_container_width=True)
    else:
        st.info("No quality data yet.")

# Drift severity distribution
drift_rows = query("""
    SELECT drift_severity, COUNT(*) AS count
    FROM pipeline.data_drift
    WHERE current_run_id = (
        SELECT current_run_id FROM pipeline.data_drift ORDER BY run_timestamp DESC LIMIT 1
    )
    GROUP BY drift_severity
""")

with col2:
    st.subheader("Drift Severity Distribution")
    if drift_rows:
        df_d = pd.DataFrame(drift_rows)
        fig2 = px.pie(df_d, names="drift_severity", values="count",
                      color="drift_severity",
                      color_discrete_map={"CRITICAL": "#e74c3c", "WARNING": "#f39c12", "STABLE": "#2ecc71"})
        st.plotly_chart(fig2, use_container_width=True)
    else:
        st.info("No drift data yet.")

# Volume trends
vol_rows = query("""
    SELECT table_name, current_row_count, previous_row_count,
           ROUND(diff_pct::numeric, 2) AS diff_pct, volume_status
    FROM pipeline.volume_trend
    ORDER BY run_timestamp DESC LIMIT 10
""")

st.subheader("Volume Trends")
if vol_rows:
    st.dataframe(pd.DataFrame(vol_rows), use_container_width=True)
else:
    st.info("No volume trend data yet.")

# Table statistics
stat_rows = query("""
    SELECT table_name, row_count, distinct_count, total_null_count, run_timestamp
    FROM pipeline.table_statistics
    ORDER BY run_timestamp DESC LIMIT 10
""")

st.subheader("Table Statistics")
if stat_rows:
    st.dataframe(pd.DataFrame(stat_rows), use_container_width=True)
