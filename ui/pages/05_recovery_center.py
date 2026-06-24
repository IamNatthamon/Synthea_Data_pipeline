import sys
import pandas as pd
import plotly.express as px
import streamlit as st

sys.path.insert(0, "/app")
from db import query

st.set_page_config(page_title="Recovery Center", layout="wide")
st.title("Recovery Center")
st.caption("Strategy library sorted by success rate. Updated by the learning engine after each incident.")

strategies = query("""
    SELECT strategy_id, strategy_name, error_type, success_rate, confidence_score,
           risk_level, attempt_count, updated_at
    FROM pipeline.recovery_strategies
    ORDER BY (success_rate * confidence_score) DESC
""")

if not strategies:
    st.info("No recovery strategies seeded yet. Run a pipeline batch to initialize.")
    st.stop()

df = pd.DataFrame(strategies)

col1, col2 = st.columns([2, 1])

with col1:
    st.subheader("Strategy Library")
    st.dataframe(
        df[["strategy_name", "error_type", "risk_level", "success_rate", "confidence_score", "attempt_count"]],
        use_container_width=True,
    )

with col2:
    st.subheader("Success Rate by Strategy")
    fig = px.bar(df, x="strategy_name", y="success_rate",
                 color="risk_level",
                 color_discrete_map={"LOW": "#2ecc71", "MEDIUM": "#f39c12", "HIGH": "#e67e22", "CRITICAL": "#e74c3c"},
                 labels={"success_rate": "Success Rate", "strategy_name": "Strategy"})
    fig.update_xaxes(tickangle=20)
    st.plotly_chart(fig, use_container_width=True)

st.divider()

# Recent incident outcomes grouped by strategy
outcomes = query("""
    SELECT strategy_applied, outcome, COUNT(*) AS count
    FROM pipeline.incidents
    WHERE strategy_applied IS NOT NULL
    GROUP BY strategy_applied, outcome
    ORDER BY strategy_applied
""")

if outcomes:
    st.subheader("Incident Outcomes by Strategy")
    df_o = pd.DataFrame(outcomes)
    fig2 = px.bar(df_o, x="strategy_applied", y="count", color="outcome",
                  barmode="group",
                  color_discrete_map={"SUCCESS": "#2ecc71", "PARTIAL": "#f39c12", "FAILED": "#e74c3c", "PENDING": "#95a5a6"})
    st.plotly_chart(fig2, use_container_width=True)
