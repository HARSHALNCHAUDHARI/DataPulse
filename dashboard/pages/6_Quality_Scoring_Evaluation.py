
# =====================================================================
# DataPulse - Quality Scoring & Evaluation
# Phase 3: Quality Scoring, Cleaning and Evaluation Dashboard
#
# This is an additional dashboard page.
# The original dashboard pages remain unchanged.
# =====================================================================

import json
from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st


# =====================================================================
# 1. PROJECT PATHS AND BRANDING
# =====================================================================

# Locate the dashboard directory and main project directory.
APP_DIR = Path(__file__).resolve().parents[1]
PROJECT_ROOT = APP_DIR.parent

# Report and asset locations.
REPORTS_DIR = PROJECT_ROOT / "reports"
ASSETS_DIR = APP_DIR / "assets"
SIDEBAR_LOGO = ASSETS_DIR / "sidebar_logo.png"


# =====================================================================
# 2. STREAMLIT PAGE CONFIGURATION
# =====================================================================

st.set_page_config(
    page_title="DataPulse | Quality Scoring & Evaluation",
    page_icon="📈",
    layout="wide",
    initial_sidebar_state="expanded",
)


# =====================================================================
# 3. DASHBOARD THEME AND SIDEBAR
# =====================================================================

st.markdown(
    """
    <style>

        /* Main dashboard background */
        .stApp {
            background-color: #0B1120;
            color: #E2E8F0;
        }

        /* Sidebar appearance */
        section[data-testid="stSidebar"] {
            background-color: #111827;
            border-right: 1px solid #263244;
        }

        /* Hide automatic navigation because branded navigation
           is managed through the application sidebar. */
        section[data-testid="stSidebar"] [data-testid="stSidebarNav"] {
            display: none;
        }

        /* Metric cards */
        div[data-testid="stMetric"] {
            background-color: #172235;
            border: 1px solid #263750;
            border-radius: 12px;
            padding: 18px;
        }

        div[data-testid="stMetricLabel"] {
            color: #94A3B8;
        }

        div[data-testid="stMetricValue"] {
            color: #F8FAFC;
        }

        /* Headings */
        h1, h2, h3 {
            color: #F8FAFC !important;
        }

        /* Dividers */
        hr {
            border-color: #263244;
        }

        /* Data tables */
        div[data-testid="stDataFrame"] {
            border: 1px solid #263750;
            border-radius: 10px;
        }

    </style>
    """,
    unsafe_allow_html=True,
)


# =====================================================================
# 4. SIDEBAR
# =====================================================================

with st.sidebar:

    # Display the project logo when available.
    if SIDEBAR_LOGO.is_file():
        st.image(
            str(SIDEBAR_LOGO),
            use_container_width=True
        )
    else:
        st.title("DataPulse")

    # Navigation back to the main dashboard.
    st.page_link(
        "app.py",
        label="Data Quality Dashboard",
        icon="🏠"
    )

    st.divider()

    st.caption("DATASET")
    st.caption("NYC TLC HVFHV")
    st.caption("October 2026")
    st.caption("Apache Spark Processing")

    st.divider()

    st.caption("QUALITY SCORING & EVALUATION")
    st.caption("Four quality dimensions")
    st.caption("Cleaning and controlled evaluation")


# =====================================================================
# 5. REPORT LOADING FUNCTIONS
# =====================================================================

def load_report(filename):
    """
    Load a JSON report from the reports directory.

    Returns:
        dict: Report contents when available.
        None: If the report is missing or invalid.
    """

    report_path = REPORTS_DIR / filename

    if not report_path.is_file():
        return None

    try:
        with report_path.open("r", encoding="utf-8") as file:
            report = json.load(file)

        if isinstance(report, dict):
            return report

        st.warning(f"{filename} does not contain a valid JSON object.")

    except (OSError, json.JSONDecodeError) as exc:
        st.warning(f"Could not read {filename}: {exc}")

    return None


def number(value, default=0.0):
    """
    Safely convert a value into a numeric format.
    """

    try:
        if value is None:
            return default

        result = float(value)

        # Avoid displaying invalid numeric values.
        if pd.isna(result):
            return default

        return result

    except (TypeError, ValueError):
        return default


def format_score(value):
    """
    Format a quality score for dashboard display.
    """

    if value is None:
        return "N/A"

    return f"{number(value):.4f}"


# =====================================================================
# 6. LOAD GENERATED DATA QUALITY REPORTS
# =====================================================================

score = load_report("quality_score_report.json")

audit = load_report("rule_audit_report.json")

cleaning = load_report("cleaning_report.json")

before_after = load_report("before_after_cleaning_report.json")

evaluation = load_report("injected_error_evaluation.json")

benchmark = load_report("spark_pandas_benchmark.json")


# =====================================================================
# 7. PAGE HEADER
# =====================================================================

st.caption("DATAPULSE / QUALITY INTELLIGENCE")

st.title("Quality Scoring & Evaluation")

st.markdown(
    """
    Analyse the overall quality of the dataset through four quality
    dimensions, cleaning impact, controlled error evaluation,
    and processing-engine benchmarks.
    """
)

st.divider()


# =====================================================================
# 8. DATASET QUALITY SCORE
# =====================================================================

st.header("Dataset Quality Score")

if score:

    overall = score.get(
        "overall_dataset_score",
        score.get("overall_score")
    )

    dimensions = score.get(
        "dataset_dimension_scores",
        {}
    )

    summary = score.get("summary", {})

    # Main quality metrics.
    col1, col2, col3 = st.columns(3)

    col1.metric(
        "Overall Dataset Score",
        f"{number(overall):.4f}/100"
        if overall is not None else "N/A"
    )

    col2.metric(
        "Scoring Version",
        score.get("version", "V3")
    )

    col3.metric(
        "Scored Columns",
        summary.get(
            "columns_scored",
            len(score.get("column_scores", {}))
        )
    )

    # -------------------------------------------------------------
    # Dataset dimension scores
    # -------------------------------------------------------------

    available_dimensions = {
        key.replace("_", " ").title(): number(value)
        for key, value in dimensions.items()
        if value is not None
    }

    if available_dimensions:

        dimension_df = pd.DataFrame({
            "Dimension": list(available_dimensions.keys()),
            "Score": list(available_dimensions.values())
        })

        fig = px.bar(
            dimension_df,
            x="Dimension",
            y="Score",
            text="Score",
            range_y=[0, 110],
            template="plotly_dark",
            title="Dataset Quality Dimension Scores"
        )

        fig.update_traces(
            texttemplate="%{text:.2f}",
            textposition="outside"
        )

        fig.update_layout(
            height=380,
            margin=dict(t=55, b=25),
            yaxis_title="Quality Score",
            xaxis_title="Quality Dimension"
        )

        st.plotly_chart(
            fig,
            use_container_width=True
        )

    # -------------------------------------------------------------
    # Column-level quality scores
    # -------------------------------------------------------------

    st.subheader("Column-Level Dimension Breakdown")

    column_rows = []

    for column, details in score.get(
        "column_scores", {}
    ).items():

        if not isinstance(details, dict):
            continue

        row = {
            "Column": column,
            "Column Score": details.get("score")
        }

        row.update(
            details.get("dimensions", {})
        )

        row["Not Applicable"] = ", ".join(
            details.get(
                "not_applicable_dimensions",
                []
            )
        )

        column_rows.append(row)

    if column_rows:

        column_df = pd.DataFrame(column_rows)

        column_df = column_df.set_index("Column")

        st.dataframe(
            column_df,
            use_container_width=True
        )

        # ---------------------------------------------------------
        # Quality score heatmap
        # ---------------------------------------------------------

        dimension_columns = [
            "completeness",
            "uniqueness",
            "validity",
            "consistency"
        ]

        available_columns = [
            name
            for name in dimension_columns
            if name in column_df.columns
        ]

        if available_columns:

            heatmap_df = column_df[
                available_columns
            ].apply(
                pd.to_numeric,
                errors="coerce"
            )

            fig = px.imshow(
                heatmap_df,
                text_auto=".2f",
                aspect="auto",
                zmin=0,
                zmax=100,
                color_continuous_scale="RdYlGn",
                template="plotly_dark",
                title="Column × Quality Dimension Heatmap"
            )

            fig.update_layout(
                height=max(
                    420,
                    24 * len(heatmap_df)
                )
            )

            st.plotly_chart(
                fig,
                use_container_width=True
            )

    else:
        st.info("Column-level scoring details are unavailable.")

    # -------------------------------------------------------------
    # Scoring methodology
    # -------------------------------------------------------------

    with st.expander(
        "Scoring Methodology and Limitations"
    ):

        methodology = score.get(
            "methodology",
            score.get("scoring_policy", {})
        )

        st.json(methodology)

else:

    st.info(
        "Quality score report is unavailable. "
        "Run src/quality_scoring_engine.py to generate it."
    )


st.divider()


# =====================================================================
# 9. CLEANING IMPACT AND BEFORE-AFTER COMPARISON
# =====================================================================

st.header("Cleaning Impact")

if before_after:

    before = before_after.get("before", {})

    after = before_after.get("after", {})

    before_score = before.get("overall_score")

    after_score = after.get("overall_score")

    # Main comparison metrics.
    col1, col2, col3 = st.columns(3)

    col1.metric(
        "Before Cleaning",
        format_score(before_score)
    )

    col2.metric(
        "After Cleaning",
        format_score(after_score)
    )

    if before_score is not None and after_score is not None:

        score_change = (
            number(after_score) - number(before_score)
        )

        col3.metric(
            "Score Change",
            f"{score_change:+.4f}"
        )

    else:

        col3.metric(
            "Score Change",
            "N/A"
        )

    # -------------------------------------------------------------
    # Dimension comparison
    # -------------------------------------------------------------

    before_dimensions = before.get(
        "dimension_scores",
        {}
    )

    after_dimensions = after.get(
        "dimension_scores",
        {}
    )

    if before_dimensions and after_dimensions:

        st.subheader(
            "Dimension-Level Before and After Comparison"
        )

        # Only compare dimensions present in both reports.
        common_dimensions = [
            dimension
            for dimension in before_dimensions
            if dimension in after_dimensions
        ]

        comparison_rows = []

        for dimension in common_dimensions:

            comparison_rows.append({
                "Quality Dimension": (
                    dimension.replace("_", " ").title()
                ),
                "Before Cleaning": number(
                    before_dimensions[dimension]
                ),
                "After Cleaning": number(
                    after_dimensions[dimension]
                )
            })

        comparison_df = pd.DataFrame(
            comparison_rows
        )

        # Convert to long format for a grouped comparison chart.
        comparison_plot_df = comparison_df.melt(
            id_vars="Quality Dimension",
            value_vars=[
                "Before Cleaning",
                "After Cleaning"
            ],
            var_name="Cleaning Stage",
            value_name="Quality Score"
        )

        fig = px.bar(
            comparison_plot_df,
            x="Quality Dimension",
            y="Quality Score",
            color="Cleaning Stage",
            barmode="group",
            text="Quality Score",
            range_y=[0, 110],
            template="plotly_dark",
            title="Quality Dimensions Before vs After Cleaning",
            color_discrete_sequence=[
                "#60A5FA",
                "#34D399"
            ]
        )

        fig.update_traces(
            texttemplate="%{text:.2f}",
            textposition="outside"
        )

        fig.update_layout(
            height=430,
            margin=dict(t=60, b=30),
            yaxis_title="Quality Score",
            xaxis_title="Quality Dimension",
            legend_title="Cleaning Stage"
        )

        st.plotly_chart(
            fig,
            use_container_width=True
        )

        # ---------------------------------------------------------
        # Dimension-level numerical comparison
        # ---------------------------------------------------------

        delta_rows = []

        for _, row in comparison_df.iterrows():

            before_value = number(
                row["Before Cleaning"]
            )

            after_value = number(
                row["After Cleaning"]
            )

            delta_rows.append({
                "Quality Dimension": row[
                    "Quality Dimension"
                ],
                "Before Cleaning": before_value,
                "After Cleaning": after_value,
                "Change": after_value - before_value
            })

        st.dataframe(
            pd.DataFrame(delta_rows),
            use_container_width=True,
            hide_index=True
        )

    else:

        st.info(
            "Dimension-level comparison is not available."
        )

    # -------------------------------------------------------------
    # Record preservation
    # -------------------------------------------------------------

    st.subheader("Record Preservation")

    change_details = before_after.get(
        "change",
        {}
    )

    st.json(change_details)

    st.caption(
        "The original raw dataset is preserved. "
        "Cleaning results are evaluated separately."
    )

elif cleaning:

    st.info(
        "Cleaning report is available, but the before-and-after "
        "quality comparison has not been generated."
    )

    st.json(cleaning)

else:

    st.info(
        "Cleaning and before-and-after reports are not available."
    )


st.divider()


# =====================================================================
# 10. CONTROLLED ERROR EVALUATION
# =====================================================================

st.header("Controlled Error Evaluation")

if evaluation:

    macro = evaluation.get(
        "macro_average",
        {}
    )

    # Macro evaluation metrics.
    col1, col2, col3 = st.columns(3)

    col1.metric(
        "Macro Precision",
        f"{number(macro.get('precision')):.3f}"
    )

    col2.metric(
        "Macro Recall",
        f"{number(macro.get('recall')):.3f}"
    )

    col3.metric(
        "Macro F1 Score",
        f"{number(macro.get('f1_score')):.3f}"
    )

    # -------------------------------------------------------------
    # Per-rule evaluation
    # -------------------------------------------------------------

    metric_rows = []

    for name, item in evaluation.get(
        "per_rule_metrics",
        {}
    ).items():

        metric_rows.append({
            "Error Type": name.replace("_", " ").title(),
            "Injected Positives": item.get(
                "injected_positive_records"
            ),
            "Detected Records": item.get(
                "detected_records"
            ),
            "Precision": item.get("precision"),
            "Recall": item.get("recall"),
            "F1 Score": item.get("f1_score")
        })

    if metric_rows:

        evaluation_df = pd.DataFrame(
            metric_rows
        )

        st.subheader(
            "Detection Performance by Error Type"
        )

        st.dataframe(
            evaluation_df,
            use_container_width=True,
            hide_index=True
        )

    else:

        st.info(
            "Per-rule evaluation metrics are unavailable."
        )

    st.caption(
        evaluation.get("methodology", "")
    )

    st.info(
        "These results measure detection against controlled "
        "synthetic errors. They do not establish perfect accuracy "
        "on every real-world dataset."
    )

else:

    st.info(
        "Controlled error evaluation report is unavailable. "
        "Run src/injected_error_evaluation.py."
    )


st.divider()


# =====================================================================
# 11. SPARK VS PANDAS BENCHMARK
# =====================================================================

st.header("Spark vs Pandas Benchmark")

if benchmark:

    benchmark_rows = []

    for item in benchmark.get("results", []):

        spark = item.get("spark", {})

        pandas_result = item.get("pandas", {})

        # Calculate total median time using the reported
        # read/count and aggregation measurements.
        spark_total = (
            number(
                spark.get(
                    "median_read_and_count_seconds"
                )
            )
            +
            number(
                spark.get(
                    "median_aggregation_seconds"
                )
            )
        )

        pandas_total = (
            number(
                pandas_result.get(
                    "median_read_seconds"
                )
            )
            +
            number(
                pandas_result.get(
                    "median_aggregation_seconds"
                )
            )
        )

        benchmark_rows.append({

            "Rows": item.get("target_rows"),

            "Spark Median Total (s)": spark_total,

            "Pandas Median Total (s)": pandas_total,

            "Spark RSS After (MB)": spark.get(
                "rss_after_mb"
            ),

            "Pandas RSS After (MB)": pandas_result.get(
                "rss_after_mb"
            ),

            "Same Sample Verified": item.get(
                "same_sample_verified"
            )
        })

    if benchmark_rows:

        benchmark_df = pd.DataFrame(
            benchmark_rows
        )

        st.subheader(
            "Benchmark Results"
        )

        st.dataframe(
            benchmark_df,
            use_container_width=True,
            hide_index=True
        )

        # ---------------------------------------------------------
        # Processing-time comparison
        # ---------------------------------------------------------

        plot_df = benchmark_df.melt(
            id_vars="Rows",
            value_vars=[
                "Spark Median Total (s)",
                "Pandas Median Total (s)"
            ],
            var_name="Processing Engine",
            value_name="Execution Time (Seconds)"
        )

        fig = px.line(
            plot_df,
            x="Rows",
            y="Execution Time (Seconds)",
            color="Processing Engine",
            markers=True,
            template="plotly_dark",
            title="Median Processing Time by Dataset Size"
        )

        fig.update_layout(
            height=420,
            margin=dict(t=60, b=30),
            xaxis_title="Number of Records",
            yaxis_title="Execution Time (Seconds)"
        )

        st.plotly_chart(
            fig,
            use_container_width=True
        )

    else:

        st.info(
            "Benchmark results are not available."
        )

    st.caption(
        benchmark.get("methodology", "")
    )

    st.info(
        "Benchmark results apply to the tested hardware, "
        "operations and sample sizes. They should not be "
        "generalised to every Spark or Pandas workload."
    )

else:

    st.info(
        "Benchmark report is unavailable. "
        "Run src/spark_pandas_benchmark.py to generate "
        "results for 100K, 1M and 10M records."
    )


st.divider()


# =====================================================================
# 12. ACCURACY AND RULE AUDIT
# =====================================================================

st.header("Rule Audit")

if audit:

    audit_summary = audit.get(
        "audit_summary",
        {}
    )

    # -------------------------------------------------------------
    # Audit summary metrics
    # -------------------------------------------------------------

    col1, col2, col3 = st.columns(3)

    col1.metric(
        "Rules Reviewed",
        audit_summary.get(
            "rules_reviewed",
            audit.get("rules_reviewed", 0)
        )
    )

    col2.metric(
        "Confirmed Defects",
        audit_summary.get(
            "confirmed_defects",
            audit.get("confirmed_defects", 0)
        )
    )

    col3.metric(
        "Investigation Candidates",
        audit_summary.get(
            "investigation_candidates",
            len(audit.get("findings", []))
        )
    )

    # Additional audit information.
    audit_col1, audit_col2 = st.columns(2)

    audit_col1.metric(
        "Composite Key Duplicate Groups",
        audit_summary.get(
            "composite_key_duplicate_groups",
            0
        )
    )

    audit_col2.metric(
        "Categorical Columns Checked",
        audit_summary.get(
            "categorical_flag_columns_checked",
            0
        )
    )

    findings = audit.get(
        "findings",
        []
    )

    if findings:

        audit_df = pd.DataFrame(findings)

        st.subheader(
            "Detailed Rule Audit Findings"
        )

        # ---------------------------------------------------------
        # Category and status filters
        # ---------------------------------------------------------

        if "category" in audit_df.columns:

            category_options = [
                "All Categories"
            ] + sorted(
                audit_df["category"]
                .dropna()
                .astype(str)
                .unique()
                .tolist()
            )

        else:

            category_options = [
                "All Categories"
            ]

        if "audit_status" in audit_df.columns:

            status_options = [
                "All Statuses"
            ] + sorted(
                audit_df["audit_status"]
                .dropna()
                .astype(str)
                .unique()
                .tolist()
            )

        else:

            status_options = [
                "All Statuses"
            ]

        filter1, filter2 = st.columns(2)

        category_filter = filter1.selectbox(
            "Filter by Audit Category",
            category_options
        )

        status_filter = filter2.selectbox(
            "Filter by Audit Status",
            status_options
        )

        filtered_df = audit_df.copy()

        if category_filter != "All Categories":

            filtered_df = filtered_df[
                filtered_df["category"].astype(str)
                == category_filter
            ]

        if status_filter != "All Statuses":

            filtered_df = filtered_df[
                filtered_df["audit_status"].astype(str)
                == status_filter
            ]

        st.dataframe(
            filtered_df,
            use_container_width=True,
            hide_index=True
        )

    else:

        st.info(
            "No detailed findings are available in the rule audit report."
        )

    st.caption(
        "A rule hit is not automatically a confirmed defect. "
        "Findings remain investigation candidates until source "
        "semantics and business rules are verified."
    )

else:

    st.info(
        "Rule audit report is unavailable. "
        "Run src/rule_audit.py to generate it."
    )


# =====================================================================
# 13. DASHBOARD FOOTER
# =====================================================================

st.divider()

st.markdown(
    """
    **DataPulse** — Intelligent Big Data Quality Monitoring Platform
    """
)

st.caption(
    "Powered by Python, Apache Spark, Streamlit and Plotly"
)
