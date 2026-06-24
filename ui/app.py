import streamlit as st

st.set_page_config(
    page_title="Self-Healing Synthea Platform",
    page_icon="🏥",
    layout="wide",
    initial_sidebar_state="expanded",
)

st.title("Self-Healing Patient Lakehouse Platform")
st.markdown(
    """
    **Enterprise Agentic Self-Healing Data Platform** — Phases 0–15

    Use the sidebar to navigate between platform views.
    """
)

col1, col2, col3 = st.columns(3)
with col1:
    st.info("Dashboard — Platform health overview")
with col2:
    st.info("AI Copilot — Chat with your data")
with col3:
    st.info("Incident Center — Healing lifecycle")
