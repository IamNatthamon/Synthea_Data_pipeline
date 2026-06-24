import sys
import pandas as pd
import streamlit as st

sys.path.insert(0, "/app")
from db import query

st.set_page_config(page_title="Data Catalog", layout="wide")
st.title("Data Catalog")

tab1, tab2 = st.tabs(["Datasets", "Glossary"])

with tab1:
    search = st.text_input("Search datasets", placeholder="patients, encounters...")
    if search:
        datasets = query(
            "SELECT dataset_id::text, name, description, owner, classification, sla_hours FROM catalog.datasets WHERE name ILIKE %s OR description ILIKE %s ORDER BY name",
            (f"%{search}%", f"%{search}%"),
        )
    else:
        datasets = query("SELECT dataset_id::text, name, description, owner, classification, sla_hours FROM catalog.datasets ORDER BY name")

    if not datasets:
        st.info("No datasets found. Run `spark/catalog/seeder.py` to seed the catalog.")
    else:
        for ds in datasets:
            with st.expander(f"**{ds['name']}** — {ds['classification'] or 'INTERNAL'}  |  SLA: {ds['sla_hours'] or '?'}h"):
                st.markdown(f"**Description:** {ds['description'] or 'N/A'}")
                st.markdown(f"**Owner:** {ds['owner'] or 'N/A'}")

                cols = query(
                    "SELECT column_name, data_type, pii_flag, nullable FROM catalog.columns WHERE dataset_id = %s::uuid ORDER BY column_name",
                    (ds["dataset_id"],),
                )
                if cols:
                    df_cols = pd.DataFrame(cols)
                    df_cols["pii_flag"] = df_cols["pii_flag"].map({True: "PII", False: ""})
                    st.dataframe(df_cols, use_container_width=True, hide_index=True)

with tab2:
    term_search = st.text_input("Search glossary", placeholder="condition, encounter, quarantine rate...")
    if term_search:
        terms = query(
            "SELECT term, definition, domain, aliases FROM catalog.glossary WHERE term ILIKE %s OR aliases::text ILIKE %s ORDER BY term",
            (f"%{term_search}%", f"%{term_search}%"),
        )
    else:
        terms = query("SELECT term, definition, domain, aliases FROM catalog.glossary ORDER BY term LIMIT 50")

    if not terms:
        st.info("No glossary terms found.")
    else:
        for t in terms:
            with st.expander(f"**{t['term']}** — {t['domain'] or ''}"):
                st.markdown(t["definition"])
                if t.get("aliases"):
                    import json
                    aliases = t["aliases"] if isinstance(t["aliases"], list) else json.loads(t["aliases"] or "[]")
                    if aliases:
                        st.caption(f"Also known as: {', '.join(aliases)}")
