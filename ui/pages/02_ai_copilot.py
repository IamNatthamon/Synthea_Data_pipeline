"""
AI Copilot chat interface.
Uses direct psycopg2-based platform context instead of Spark-based load_context().
"""
import os
import sys

import streamlit as st

sys.path.insert(0, "/app")
from db import query

st.set_page_config(page_title="AI Copilot", layout="wide")
st.title("AI Copilot")
st.caption("Mode 1: Platform Q&A  |  Mode 2: Text-to-SQL  |  Mode 3: Diagnostic")

if "messages" not in st.session_state:
    st.session_state.messages = []

for msg in st.session_state.messages:
    with st.chat_message(msg["role"]):
        st.write(msg["content"])


def _build_platform_context() -> str:
    health_rows = query("""
        SELECT health_score, health_label, dq_score, drift_score, run_timestamp
        FROM pipeline.pipeline_health ORDER BY run_timestamp DESC LIMIT 1
    """)
    run_rows = query("""
        SELECT batch_id, status, total_rows, quarantined_rows, quarantine_rate
        FROM pipeline.runs ORDER BY created_at DESC LIMIT 3
    """)
    drift_rows = query("""
        SELECT table_name, column_name, drift_severity, current_failed_rows
        FROM pipeline.data_drift WHERE drift_severity != 'STABLE'
        ORDER BY run_timestamp DESC LIMIT 5
    """)

    parts = []
    if health_rows:
        h = health_rows[0]
        parts.append(f"Health: score={h['health_score']}, label={h['health_label']}, dq={h['dq_score']}, drift={h['drift_score']}")
    if run_rows:
        parts.append("Recent runs: " + "; ".join(
            f"batch={r['batch_id']} status={r['status']} quarantine_rate={r['quarantine_rate']}"
            for r in run_rows
        ))
    if drift_rows:
        parts.append("Drift alerts: " + "; ".join(
            f"{r['table_name']}.{r['column_name']}={r['drift_severity']}"
            for r in drift_rows
        ))
    return "\n".join(parts)

def _ask_copilot(question: str) -> str:
    try:
        os.environ.setdefault("PYTHONPATH", "/app")
        sys.path.insert(0, "/app")

        from spark.ai.copilot import ask

        context = _build_platform_context()
        return ask(question, context)

    except Exception:
        import traceback
        return traceback.format_exc()

if prompt := st.chat_input("Ask about your data platform..."):
    st.session_state.messages.append({"role": "user", "content": prompt})
    with st.chat_message("user"):
        st.write(prompt)

    with st.chat_message("assistant"):
        with st.spinner("Thinking..."):
            response = _ask_copilot(prompt)
        st.write(response)

    st.session_state.messages.append({"role": "assistant", "content": response})

if st.button("Clear conversation"):
    st.session_state.messages = []
    st.rerun()

   
