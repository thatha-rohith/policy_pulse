"""Interactive Streamlit dashboard for the Policy Benchmarking Pipeline."""
from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd
import streamlit as st

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT / "src") not in sys.path:
    sys.path.insert(0, str(ROOT / "src"))

from pipeline.db.database import PolicyDatabase

st.set_page_config(page_title="Policy Benchmarking Pipeline", layout="wide", page_icon="🩺")
st.title("Payment Integrity: Payer Policy Benchmarking Dashboard")
st.caption(
    "Benchmarks commercial payer coverage & payment policies against CMS Medicare baselines. "
    "All variations are presented as review leads with verified source citations."
)

db_path = ROOT / "data" / "db" / "policies.sqlite"
if not db_path.exists():
    st.warning("No database found yet. Run `python -m pipeline run-all` first.")
    st.stop()

db = PolicyDatabase(db_path)
records = db.list_extracted_policies(latest_only=True)
findings = db.list_variation_findings()
diffs = db.list_version_diffs()
eval_run = db.latest_eval_run()

# Sidebar filters
with st.sidebar:
    st.header("Filters")
    all_payers = sorted({f["payer"] for f in findings})
    all_topics = sorted({r["topic_id"] for r in records})
    sel_sev = st.multiselect("Severity", ["HIGH", "MEDIUM", "LOW"], default=["HIGH", "MEDIUM", "LOW"])
    sel_payers = st.multiselect("Commercial Payers", all_payers, default=all_payers)
    only_verified = st.checkbox("Verified citations only", value=False)
    st.divider()
    st.caption("IP Compliance: CPT/HCPCS code numbers only. AMA descriptions & InterQual/MCG criteria excluded.")

col1, col2, col3, col4 = st.columns(4)
col1.metric("Policies Indexed", len(records))
col2.metric("High-Severity Leads", sum(1 for f in findings if f["severity"] == "HIGH"))
col3.metric("Validation Macro F1", f"{eval_run['macro_f1']:.1%}" if eval_run else "N/A")
col4.metric("Citation Grounding", f"{eval_run['citation_grounding_rate']:.1%}" if eval_run else "N/A")

tab_matrix, tab_compare, tab_diffs, tab_eval = st.tabs([
    "1. Matrix & Leads", "2. Side-by-Side Inspector", "3. Version Diffs", "4. Validation & Trust"
])

with tab_matrix:
    filtered = [
        f for f in findings
        if f["severity"] in sel_sev
        and f["payer"] in sel_payers
        and (not only_verified or f["payer_citation"]["verified"])
    ]
    if not filtered:
        st.info("No variation findings match the selected filters.")
    else:
        df = pd.DataFrame([
            {
                "Severity": f["severity"],
                "Score": f["severity_score"],
                "Topic": f["topic_name"],
                "Payer": f["payer"].upper(),
                "Dimension": f["dimension"],
                "Payer Value": f["payer_value"],
                "Medicare Baseline": f["baseline_value"],
                "Citation": f"p.{f['payer_citation']['page']} ({f['payer_citation']['section']})",
                "Verified": f["payer_citation"]["verified"],
                "Audit Hypothesis": f["audit_hypothesis"],
            }
            for f in filtered
        ])
        pivot = df.pivot_table(index="Topic", columns="Payer", values="Score", aggfunc="max", fill_value=0)
        st.subheader("Max Divergence Score Matrix (vs. Medicare)")
        st.dataframe(pivot, use_container_width=True)
        st.subheader("Detailed Audit Leads")
        st.dataframe(df, use_container_width=True, hide_index=True)

with tab_compare:
    selected_topic = st.selectbox("Select Policy Topic", all_topics)
    topic_recs = [r for r in records if r["topic_id"] == selected_topic]
    cols = st.columns(min(max(len(topic_recs), 1), 3))
    for idx, rec in enumerate(topic_recs):
        with cols[idx % len(cols)]:
            st.subheader(f"{rec['payer'].upper()} ({rec['policy_id']})")
            st.caption(f"Effective: {rec['effective_date']} · Method: {rec['extraction_method']}")
            if rec.get("proprietary_criteria_redacted"):
                st.warning("Proprietary InterQual/MCG reference detected and excluded.")
            st.markdown("**Procedure Codes:** " + ", ".join(f"`{c['code']}`" for c in rec.get("procedure_codes", [])))
            st.markdown("**Diagnosis Codes:** " + ", ".join(f"`{c['code']}`" for c in rec.get("diagnosis_codes", [])))
            for field in ("coverage_decision", "prior_authorization", "frequency_limits", "clinical_criteria", "modifier_rules"):
                item = rec[field]
                cit = item["citation"]
                badge = "Verified" if cit["verified"] else "Unverified"
                st.markdown(f"**{field.replace('_', ' ').title()}:** `{item['value']}` *(conf: {item['confidence']:.2f})*")
                st.caption(f"[{badge} · p.{cit['page']} · {cit['section']}] \"{cit['exact_quote']}\"")

with tab_diffs:
    if not diffs:
        st.info("No multi-version policy diffs available.")
    for d in diffs:
        with st.expander(f"{d['payer'].upper()} · {d['policy_id']} ({d['from_effective_date']} -> {d['to_effective_date']})", expanded=True):
            for c in d["changes"]:
                st.json(c)

with tab_eval:
    if not eval_run:
        st.info("Run `python -m pipeline eval` to generate validation metrics.")
    else:
        st.write(f"**Run timestamp:** {eval_run['run_at']} · **Policies evaluated:** {eval_run['policies_evaluated']}")
        st.dataframe(pd.DataFrame(eval_run["details"])[
            ["payer", "policy_id", "precision", "recall", "f1", "citation_grounding_rate"]
        ], use_container_width=True, hide_index=True)
