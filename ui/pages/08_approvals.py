"""
Human-in-the-Loop Approval Center
Review and approve/reject CRITICAL recovery actions pending from the self-healing pipeline.
"""
import sys
import streamlit as st

sys.path.insert(0, "/app")
from db import query, get_conn

st.set_page_config(page_title="Approval Center", layout="wide")
st.title("Approval Center")
st.caption("Review CRITICAL recovery actions before the pipeline proceeds.")

def _update_approval(suggestion_id: int, decision: str) -> None:
    conn = get_conn()
    with conn.cursor() as cur:
        cur.execute("""
            UPDATE pipeline.ai_suggestions
            SET status = %s, reviewed_by = 'streamlit-ui', reviewed_at = NOW()
            WHERE id = %s AND status = 'pending'
        """, (decision, suggestion_id))
    conn.commit()

pending = query("""
    SELECT id, suggestion_type, question, ai_response, created_at
    FROM pipeline.ai_suggestions
    WHERE status = 'pending'
    ORDER BY created_at DESC
""")

all_recent = query("""
    SELECT id, suggestion_type, status, reviewed_by, reviewed_at, created_at
    FROM pipeline.ai_suggestions
    ORDER BY created_at DESC
    LIMIT 20
""")

if not pending:
    st.success("No pending approvals — pipeline is running freely.")
else:
    st.warning(f"{len(pending)} action(s) waiting for approval")

st.divider()

if pending:
    st.subheader("Pending Actions")
    for item in pending:
        with st.expander(f"[#{item['id']}] {item['suggestion_type']} — {str(item['created_at'])[:19]}", expanded=True):
            if item["question"]:
                st.markdown(f"**Context:** {item['question']}")
            st.markdown("**AI Response / Action Detail:**")
            st.code(item["ai_response"], language="text")

            col_approve, col_reject, _ = st.columns([1, 1, 4])
            if col_approve.button("Approve", key=f"approve_{item['id']}", type="primary"):
                _update_approval(item["id"], "approved")
                st.success(f"#{item['id']} approved — pipeline will proceed.")
                st.rerun()
            if col_reject.button("Reject", key=f"reject_{item['id']}"):
                _update_approval(item["id"], "rejected")
                st.error(f"#{item['id']} rejected.")
                st.rerun()

st.divider()
st.subheader("Recent History")
if all_recent:
    import pandas as pd
    df = pd.DataFrame(all_recent)
    df["created_at"] = df["created_at"].astype(str).str[:19]
    df["reviewed_at"] = df["reviewed_at"].astype(str).str[:19].replace("None", "—")
    st.dataframe(df[["id", "suggestion_type", "status", "reviewed_by", "reviewed_at", "created_at"]],
                 use_container_width=True)
