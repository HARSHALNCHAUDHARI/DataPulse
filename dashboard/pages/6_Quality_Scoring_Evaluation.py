# =====================================================================
# DataPulse - Quality Scoring & Evaluation
# Additional Streamlit page; the existing dashboard pages are unchanged.
# =====================================================================

import json
from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st


# ---------------------------------------------------------------------
# Project paths and branding
# ---------------------------------------------------------------------
APP_DIR = Path(__file__).resolve().parents[1]
PROJECT_ROOT = APP_DIR.parent
REPORTS_DIR = PROJECT_ROOT / "reports"
ASSETS_DIR = APP_DIR / "assets"
SIDEBAR_LOGO = ASSETS_DIR / "sidebar_logo.png"

st.set_page_config(
    page_title="DataPulse | Quality Scoring & Evaluation",
    page_icon="📈",
    layout="wide",
    initial_sidebar_state="expanded",
)


# ---------------------------------------------------------------------
# Match the existing DataPulse dashboard theme and sidebar
# ---------------------------------------------------------------------
st.markdown(
    """
    <style>
        .stApp { background-color: #0B1120; color: #E2E8F0; }
        section[data-testid="stSidebar"] {
            background-color: #111827;
            border-right: 1px solid #263244;
        }
        /* Hide the automatic multipage list; use the branded link below. */
        section[data-testid="stSidebar"] [data-testid="stSidebarNav"] {
            display: none;
        }
        div[data-testid="stMetric"] {
            background-color: #172235;
            border: 1px solid #263750;
            border-radius: 12px;
            padding: 18px;
        }
        div[data-testid="stMetricLabel"] { color: #94A3B8; }
        div[data-testid="stMetricValue"] { color: #F8FAFC; }
        h1, h2, h3 { color: #F8FAFC !important; }
        hr { border-color: #263244; }
        div[data-testid="stDataFrame"] {
            border: 1px solid #263750;
            border-radius: 10px;
        }
    </style>
    """,
    unsafe_allow_html=True,
)

with st.sidebar:
    if SIDEBAR_LOGO.is_file():
        st.image(str(SIDEBAR_LOGO), use_container_width=True)
    else:
        st.title("DataPulse")

    # Link back to the original dashboard, positioned immediately below the logo.
    st.page_link("app.py", label="Data Quality Dashboard", icon="🏠")
    st.divider()
    st.caption("DATASET")
    st.caption("NYC TLC HVFHV")
    st.caption("October 2026")
    st.caption("Apache Spark Processing")
    st.divider()
    st.caption("QUALITY SCORING & EVALUATION")
    st.caption("Four quality dimensions")
    st.caption("Cleaning and controlled evaluation")


# ---------------------------------------------------------------------
# Report loading helpers
# ---------------------------------------------------------------------
def load_report(filename):
    """Load a JSON report safely; return None when it is unavailable."""
    path = REPORTS_DIR / filename
    if not path.is_file():
        return None
    try:
        with path.open("r", encoding="utf-8") as file:
            data = json.load(file)
        return data if isinstance(data, dict) else None
    except (OSError, json.JSONDecodeError) as exc:
        st.warning(f"Could not read {filename}: {exc}")
        return None


def number(value, default=0.0):
    """Convert report values safely for display and charts."""
    try:
        return default if value is None else float(value)
    except (TypeError, ValueError):
        return default


score = load_report("quality_score_report.json")
audit = load_report("rule_audit_report.json")
cleaning = load_report("cleaning_report.json")
before_after = load_report("before_after_cleaning_report.json")
evaluation = load_report("injected_error_evaluation.json")
benchmark = load_report("spark_pandas_benchmark.json")


# ---------------------------------------------------------------------
# Page header
# ---------------------------------------------------------------------
st.caption("DATAPULSE / QUALITY INTELLIGENCE")
st.title("Quality Scoring & Evaluation")
st.markdown(
    "Four-dimensional quality scoring, controlled error detection, "
    "cleaning impact and processing-engine benchmarks."
)
st.divider()


# ---------------------------------------------------------------------
# Dataset quality score
# ---------------------------------------------------------------------
st.header("Dataset quality score")
if score:
    overall = score.get("overall_dataset_score", score.get("overall_score"))
    dims = score.get("dataset_dimension_scores", {})
    summary = score.get("summary", {})
    col1, col2, col3 = st.columns(3)
    col1.metric(
        "Overall dataset score",
        f"{number(overall):.4f}/100" if overall is not None else "N/A",
    )
    col2.metric("Scoring version", score.get("version", "V3"))
    col3.metric(
        "Scored columns",
        summary.get("columns_scored", len(score.get("column_scores", {}))),
    )

    available_dims = {
        key.replace("_", " ").title(): number(value)
        for key, value in dims.items()
        if value is not None
    }
    if available_dims:
        dim_df = pd.DataFrame(
            {"Dimension": list(available_dims), "Score": list(available_dims.values())}
        )
        fig = px.bar(
            dim_df,
            x="Dimension",
            y="Score",
            text="Score",
            range_y=[0, 100],
            template="plotly_dark",
            title="Dataset dimension scores",
        )
        fig.update_traces(texttemplate="%{text:.2f}", textposition="outside")
        fig.update_layout(height=380, margin=dict(t=55, b=25))
        st.plotly_chart(fig, use_container_width=True)

    st.subheader("Column-level dimension breakdown")
    rows = []
    for column, details in score.get("column_scores", {}).items():
        if not isinstance(details, dict):
            continue
        row = {"Column": column, "Column score": details.get("score")}
        row.update(details.get("dimensions", {}))
        row["Not applicable"] = ", ".join(
            details.get("not_applicable_dimensions", [])
        )
        rows.append(row)
    if rows:
        frame = pd.DataFrame(rows).set_index("Column")
        st.dataframe(frame, use_container_width=True)
        dim_cols = [
            name for name in ("completeness", "uniqueness", "validity", "consistency")
            if name in frame.columns
        ]
        if dim_cols:
            fig = px.imshow(
                frame[dim_cols],
                text_auto=".2f",
                aspect="auto",
                zmin=0,
                zmax=100,
                color_continuous_scale="RdYlGn",
                template="plotly_dark",
                title="Column × dimension score heatmap",
            )
            fig.update_layout(height=max(420, 24 * len(frame)))
            st.plotly_chart(fig, use_container_width=True)
    with st.expander("Scoring methodology and limitations"):
        st.json(score.get("methodology", score.get("scoring_policy", {})))
else:
    st.info("Run src/quality_scoring_engine.py to generate the quality score report.")

st.divider()


# ---------------------------------------------------------------------
# Cleaning impact
# ---------------------------------------------------------------------
st.header("Cleaning impact")
if before_after:
    before = before_after.get("before", {})
    after = before_after.get("after", {})
    before_score = before.get("overall_score")
    after_score = after.get("overall_score")
    col1, col2, col3 = st.columns(3)
    col1.metric("Before cleaning", f"{number(before_score):.4f}" if before_score is not None else "N/A")
    col2.metric("After cleaning", f"{number(after_score):.4f}" if after_score is not None else "N/A")
    col3.metric(
        "Score change",
        f"{number(after_score) - number(before_score):+.4f}"
        if before_score is not None and after_score is not None else "N/A",
    )

    before_dims = before.get("dimension_scores", {})
    after_dims = after.get("dimension_scores", {})
    if before_dims and after_dims:
        comparison = pd.DataFrame({"Before cleaning": before_dims, "After cleaning": after_dims})
        comparison.index.name = "Quality dimension"
        st.subheader("Dimension-level before and after comparison")
        st.bar_chart(comparison)
        delta_rows = []
        for dimension in comparison.index:
            b = number(comparison.loc[dimension, "Before cleaning"])
            a = number(comparison.loc[dimension, "After cleaning"])
            delta_rows.append({
                "Dimension": str(dimension).replace("_", " ").title(),
                "Before cleaning": b,
                "After cleaning": a,
                "Change": a - b,
            })
        st.dataframe(pd.DataFrame(delta_rows), use_container_width=True, hide_index=True)
    st.subheader("Record preservation")
    st.json(before_after.get("change", {}))
elif cleaning:
    st.info("Cleaning completed. Run the before/after analysis to show comparable quality scores.")
    st.json(cleaning)
else:
    st.info("Cleaning and before/after reports are not available yet.")

st.divider()


# ---------------------------------------------------------------------
# Controlled error evaluation
# ---------------------------------------------------------------------
st.header("Controlled error evaluation")
if evaluation:
    macro = evaluation.get("macro_average", {})
    col1, col2, col3 = st.columns(3)
    col1.metric("Macro precision", f"{number(macro.get('precision')):.3f}")
    col2.metric("Macro recall", f"{number(macro.get('recall')):.3f}")
    col3.metric("Macro F1", f"{number(macro.get('f1_score')):.3f}")

    metric_rows = []
    for name, item in evaluation.get("per_rule_metrics", {}).items():
        metric_rows.append({
            "Error type": name.replace("_", " ").title(),
            "Injected positives": item.get("injected_positive_records"),
            "Detected": item.get("detected_records"),
            "Precision": item.get("precision"),
            "Recall": item.get("recall"),
            "F1": item.get("f1_score"),
        })
    if metric_rows:
        st.dataframe(pd.DataFrame(metric_rows), use_container_width=True, hide_index=True)
    st.caption(evaluation.get("methodology", ""))
    st.info(
        "These results measure detection against controlled synthetic errors. "
        "They do not establish perfect accuracy on every real-world dataset."
    )
else:
    st.info("Run src/injected_error_evaluation.py to generate precision, recall and F1 results.")

st.divider()


# ---------------------------------------------------------------------
# Spark versus Pandas benchmark
# ---------------------------------------------------------------------
st.header("Spark vs Pandas benchmark")
if benchmark:
    benchmark_rows = []
    for item in benchmark.get("results", []):
        spark = item.get("spark", {})
        pandas_result = item.get("pandas", {})
        benchmark_rows.append({
            "Rows": item.get("target_rows"),
            "Spark median total (s)": (
                number(spark.get("median_read_and_count_seconds"))
                + number(spark.get("median_aggregation_seconds"))
            ),
            "Pandas median total (s)": (
                number(pandas_result.get("median_read_seconds"))
                + number(pandas_result.get("median_aggregation_seconds"))
            ),
            "Spark RSS after (MB)": spark.get("rss_after_mb"),
            "Pandas RSS after (MB)": pandas_result.get("rss_after_mb"),
            "Same sample verified": item.get("same_sample_verified"),
        })
    if benchmark_rows:
        benchmark_df = pd.DataFrame(benchmark_rows)
        st.dataframe(benchmark_df, use_container_width=True, hide_index=True)
        plot_df = benchmark_df.melt(
            id_vars="Rows",
            value_vars=["Spark median total (s)", "Pandas median total (s)"],
            var_name="Engine",
            value_name="Seconds",
        )
        fig = px.line(
            plot_df,
            x="Rows",
            y="Seconds",
            color="Engine",
            markers=True,
            template="plotly_dark",
            title="Median processing time by data size",
        )
        fig.update_layout(height=400)
        st.plotly_chart(fig, use_container_width=True)
    st.caption(benchmark.get("methodology", ""))
    st.info(
        "Benchmark results apply to the tested hardware, operations and sample sizes. "
        "They should not be generalised to every Spark or Pandas workload."
    )
else:
    st.info("Run src/spark_pandas_benchmark.py to generate benchmark results for 100K, 1M and 10M rows.")

st.divider()


# ---------------------------------------------------------------------
# Accuracy and rule audit
# ---------------------------------------------------------------------
st.header("Rule audit")
if audit:
    audit_summary = audit.get("audit_summary", {})
    col1, col2, col3 = st.columns(3)
    col1.metric("Rules reviewed", audit_summary.get("rules_reviewed", audit.get("rules_reviewed", 0)))
    col2.metric("Confirmed defects", audit_summary.get("confirmed_defects", audit.get("confirmed_defects", 0)))
    col3.metric("Investigation candidates", audit_summary.get("investigation_candidates", len(audit.get("findings", []))))
    findings = audit.get("findings", [])
    if findings:
        audit_df = pd.DataFrame(findings)
        category_options = ["All Categories"] + sorted(audit_df.get("category", pd.Series(dtype=str)).dropna().astype(str).unique().tolist())
        status_options = ["All Statuses"] + sorted(audit_df.get("audit_status", pd.Series(dtype=str)).dropna().astype(str).unique().tolist())
        f1, f2 = st.columns(2)
        category_filter = f1.selectbox("Filter by audit category", category_options)
        status_filter = f2.selectbox("Filter by audit status", status_options)
        if category_filter != "All Categories":
            audit_df = audit_df[audit_df["category"] == category_filter]
        if status_filter != "All Statuses":
            audit_df = audit_df[audit_df["audit_status"] == status_filter]
        st.dataframe(audit_df, use_container_width=True, hide_index=True)
    st.caption(
        "A rule hit is not automatically a confirmed defect. Findings remain "
        "investigation candidates until source semantics and business rules are verified."
    )
else:
    st.info("Rule audit report is not available.")


# ---------------------------------------------------------------------
# Footer
# ---------------------------------------------------------------------
st.divider()
st.markdown("**DataPulse** — Intelligent Big Data Quality Monitoring Platform")
st.caption("Powered by Python, Apache Spark, Streamlit and Plotly")
