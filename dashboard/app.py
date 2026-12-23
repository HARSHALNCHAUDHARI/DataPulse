# =====================================================================
# DataPulse - Intelligent Big Data Quality Monitoring Platform
# Dashboard: Streamlit
# Phase 1 + Phase 2 Dashboard Integration
# =====================================================================

import json
from pathlib import Path

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st


# =====================================================================
# 1. PROJECT PATHS
# =====================================================================

APP_DIR = Path(__file__).resolve().parent
PROJECT_ROOT = APP_DIR.parent

REPORT_DIR = PROJECT_ROOT / "reports"
ASSETS_DIR = APP_DIR / "assets"

FAVICON_PATH = ASSETS_DIR / "favicon.png"
SIDEBAR_LOGO_PATH = ASSETS_DIR / "sidebar_logo.png"

PROFILE_FILE = REPORT_DIR / "data_profile.json"
DUPLICATE_FILE = REPORT_DIR / "duplicate_analysis_report.json"
QUALITY_FILE = REPORT_DIR / "data_quality_report.json"
CONSOLIDATED_FILE = REPORT_DIR / "consolidated_quality_report.json"
CLASSIFIED_FILE = REPORT_DIR / "classified_quality_report.json"


# =====================================================================
# 2. PAGE CONFIGURATION
# =====================================================================

st.set_page_config(
    page_title="DataPulse | Quality Monitoring",
    page_icon=str(FAVICON_PATH) if FAVICON_PATH.exists() else "📊",
    layout="wide",
    initial_sidebar_state="expanded"
)


# =====================================================================
# 3. DASHBOARD THEME
# =====================================================================

st.markdown(
    """
    <style>
        .stApp {
            background-color: #0B1120;
            color: #E2E8F0;
        }

        section[data-testid="stSidebar"] {
            background-color: #111827;
            border-right: 1px solid #263244;
        }

        /* Hide Streamlit's automatic page list; the page link is placed below the logo. */
        section[data-testid="stSidebar"] [data-testid="stSidebarNav"] {
            display: none;
        }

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

        h1, h2, h3 {
            color: #F8FAFC !important;
        }

        hr {
            border-color: #263244;
        }

        div[data-testid="stDataFrame"] {
            border: 1px solid #263750;
            border-radius: 10px;
        }
    </style>
    """,
    unsafe_allow_html=True
)


# =====================================================================
# 4. REPORT LOADING FUNCTIONS
# =====================================================================

@st.cache_data(show_spinner=False)
def load_json_report(file_path_string, modified_time):
    """Load a JSON report and refresh cache when its file changes."""

    file_path = Path(file_path_string)

    if not file_path.is_file():
        return None

    try:
        with file_path.open("r", encoding="utf-8") as file:
            report = json.load(file)

        return report if isinstance(report, dict) else None

    except (json.JSONDecodeError, OSError) as error:
        st.error(f"Unable to load {file_path.name}: {error}")
        return None


def get_report(file_path):
    """Load a report using its current modification timestamp."""

    modified_time = (
        file_path.stat().st_mtime
        if file_path.is_file()
        else None
    )

    return load_json_report(str(file_path), modified_time)


def safe_dict(value):
    """Return a dictionary or an empty dictionary."""

    return value if isinstance(value, dict) else {}


def safe_list(value):
    """Return a list or an empty list."""

    return value if isinstance(value, list) else []


def safe_number(value, default=0):
    """Convert a value to a number without breaking the dashboard."""

    try:
        return default if value is None else float(value)
    except (TypeError, ValueError):
        return default


def format_count(value):
    """Format a value as a whole-number count."""

    return f"{int(safe_number(value)):,}"


# =====================================================================
# 5. LOAD REPORTS
# =====================================================================

profile = get_report(PROFILE_FILE)
duplicates = get_report(DUPLICATE_FILE)
quality = get_report(QUALITY_FILE)
consolidated = get_report(CONSOLIDATED_FILE)
classified = get_report(CLASSIFIED_FILE)


# =====================================================================
# 6. CHECK REQUIRED PHASE 1 REPORTS
# =====================================================================

missing_reports = []

if profile is None:
    missing_reports.append(PROFILE_FILE.name)

if duplicates is None:
    missing_reports.append(DUPLICATE_FILE.name)

if quality is None:
    missing_reports.append(QUALITY_FILE.name)

if missing_reports:
    st.title("DataPulse")
    st.error("One or more required Phase 1 reports could not be loaded.")
    st.write("Project directory:", str(PROJECT_ROOT))
    st.write("Reports directory:", str(REPORT_DIR))

    for report_name in missing_reports:
        st.write(f"- {report_name}")

    st.info("Generate the Phase 1 reports before opening the dashboard.")
    st.stop()


# =====================================================================
# 7. EXTRACT PHASE 1 METRICS
# =====================================================================

total_records = profile.get("total_rows", 0)
total_columns = profile.get("total_columns", 0)
total_cells = profile.get("total_cells", 0)

completeness = safe_dict(profile.get("completeness"))

total_missing = completeness.get("total_missing_values", 0)
overall_missing = completeness.get("overall_missing_percentage", 0)
overall_completeness = completeness.get(
    "overall_completeness_percentage", 0
)

missing_summary = safe_dict(
    completeness.get("missing_value_summary")
)

duplicate_groups = duplicates.get("duplicate_groups", 0)
duplicate_percentage = duplicates.get("duplicate_percentage", 0)
distinct_records = duplicates.get("distinct_records", 0)

validation_results = safe_dict(
    quality.get("validation_results")
)

phase1_findings = safe_list(quality.get("findings"))


# =====================================================================
# 8. EXTRACT PHASE 2 REPORT DATA
# =====================================================================

consolidated_summary = safe_dict(
    consolidated.get("summary")
)

classified_summary = safe_dict(
    classified.get("summary")
)

classified_findings = safe_list(
    classified.get("findings")
)

advanced_quality = safe_dict(
    classified.get("advanced_quality_analysis")
)

categorical_analysis = safe_dict(
    advanced_quality.get("categorical_analysis")
)

statistical_analysis = safe_dict(
    advanced_quality.get("statistical_anomalies")
)

# Prefer classified findings. Fall back to consolidated findings.
dashboard_findings = (
    classified_findings
    if classified_findings
    else safe_list(consolidated.get("findings"))
)

phase2_available = (
    consolidated is not None
    or classified is not None
)


# =====================================================================
# 9. PREPARE VALIDATION DATA
# =====================================================================

validation_rows = []

for check_name, result in validation_results.items():

    if not isinstance(result, dict):
        continue

    affected_records = safe_number(
        result.get("affected_records")
    )

    affected_percentage = safe_number(
        result.get("affected_percentage")
    )

    validation_rows.append({
        "Validation Check": check_name,
        "Affected Records": int(affected_records),
        "Affected Percentage": affected_percentage,
        "Status": (
            "Finding detected"
            if affected_records > 0
            else "No finding"
        )
    })


validation_df = pd.DataFrame(
    validation_rows,
    columns=[
        "Validation Check",
        "Affected Records",
        "Affected Percentage",
        "Status"
    ]
)


# =====================================================================
# 10. PREPARE COMPLETENESS DATA
# =====================================================================

completeness_rows = []

for column_name, details in missing_summary.items():

    if not isinstance(details, dict):
        continue

    completeness_rows.append({
        "Column": column_name,
        "Missing Values": details.get("missing_count", 0),
        "Non-Missing Values": details.get("non_missing_count", 0),
        "Missing Percentage": details.get("missing_percentage", 0),
        "Completeness Percentage": details.get(
            "completeness_percentage", 0
        )
    })


completeness_df = pd.DataFrame(
    completeness_rows,
    columns=[
        "Column",
        "Missing Values",
        "Non-Missing Values",
        "Missing Percentage",
        "Completeness Percentage"
    ]
)


# =====================================================================
# 11. PREPARE CLASSIFIED FINDINGS DATA
# =====================================================================

finding_rows = []

for finding in dashboard_findings:

    if not isinstance(finding, dict):
        continue

    classification = safe_dict(
        finding.get("classification")
    )

    investigation = safe_dict(
        finding.get("investigation")
    )

    overlap = safe_dict(
        finding.get("overlap_analysis")
    )

    finding_rows.append({
        "Finding ID": finding.get("finding_id", "Not assigned"),
        "Category": classification.get(
            "category",
            finding.get("category", "unclassified")
        ),
        "Issue": finding.get("issue", "Unnamed finding"),
        "Severity": classification.get(
            "severity",
            finding.get("severity", "unclassified")
        ),
        "Priority Rank": classification.get("priority_rank"),
        "Affected Records": int(
            safe_number(finding.get("affected_records"))
        ),
        "Affected Percentage": safe_number(
            finding.get("affected_percentage")
        ),
        "Status": finding.get(
            "status",
            "requires_investigation"
        ),
        "Recommendation": investigation.get(
            "recommendation",
            "Review the finding and verify the relevant business rule."
        ),
        "Overlap Detected": overlap.get(
            "overlap_detected",
            bool(finding.get("overlap_group"))
        ),
        "Overlap Group": overlap.get(
            "overlap_group",
            finding.get("overlap_group")
        ),
        "Source Report": finding.get(
            "source_report",
            "Not specified"
        )
    })


findings_df = pd.DataFrame(finding_rows)


# =====================================================================
# 12. PREPARE CATEGORY AND SEVERITY SUMMARIES
# =====================================================================

category_counts = safe_dict(
    classified_summary.get("findings_by_category")
)

severity_counts = safe_dict(
    classified_summary.get("findings_by_severity")
)

# Build fallback summaries if the classified report is unavailable.
if not category_counts and not findings_df.empty:
    category_counts = (
        findings_df["Category"]
        .fillna("unclassified")
        .astype(str)
        .str.lower()
        .value_counts()
        .to_dict()
    )

if not severity_counts and not findings_df.empty:
    severity_counts = (
        findings_df["Severity"]
        .fillna("unclassified")
        .astype(str)
        .str.lower()
        .value_counts()
        .to_dict()
    )

category_order = [
    "completeness",
    "validity",
    "consistency",
    "uniqueness",
    "statistical_anomaly"
]

category_chart_df = pd.DataFrame([
    {
        "Category": category.replace("_", " ").title(),
        "Findings": int(safe_number(category_counts.get(category, 0)))
    }
    for category in category_order
])

severity_order = [
    "high",
    "medium",
    "low",
    "unclassified"
]

severity_chart_df = pd.DataFrame([
    {
        "Severity": severity.title(),
        "Findings": int(safe_number(severity_counts.get(severity, 0)))
    }
    for severity in severity_order
])


# =====================================================================
# 13. SIDEBAR NAVIGATION AND BRANDING
# =====================================================================

with st.sidebar:

    # Preserve the existing sidebar logo.
    if SIDEBAR_LOGO_PATH.exists():
        st.image(
            str(SIDEBAR_LOGO_PATH),
            use_container_width=True
        )
    else:
        st.title("DataPulse")

    # Keep the additional analytics page directly below the DataPulse logo.
    # Use an absolute path so Streamlit resolves the page consistently
    # when the app is launched from Streamlit Community Cloud.
    phase3_page_path = (
        APP_DIR / "pages" / "6_Quality_Scoring_Evaluation.py"
    ).resolve()

    if phase3_page_path.is_file():
        st.page_link(
            str(phase3_page_path),
            label="Quality Scoring Evaluation",
            icon="📈"
        )
    else:
        st.warning(
            "Quality Scoring Evaluation page was not found. "
            f"Expected file: {phase3_page_path}"
        )

    st.divider()
    st.caption("NAVIGATION")

    selected_page = st.radio(
        "NAVIGATION",
        [
            "Overview",
            "Completeness Analysis",
            "Validation Analysis",
            "Quality Findings",
            "Finding Intelligence",
            "Dataset Profile"
        ],
        index=0,
        label_visibility="collapsed"
    )

    st.divider()
    st.subheader("Dataset")
    st.caption("NYC TLC HVFHV")
    st.caption("October 2026")
    st.caption("Apache Spark Processing")

    st.divider()
    st.caption("REPORT STATUS")

    st.write(
        "Phase 1 reports: Available"
    )

    st.write(
        "Consolidated report: "
        + ("Available" if consolidated is not None else "Not available")
    )

    st.write(
        "Classified report: "
        + ("Available" if classified is not None else "Not available")
    )

    st.divider()

    if st.button("↻ Refresh Dashboard", use_container_width=True):
        st.cache_data.clear()
        st.rerun()


# =====================================================================
# 14. MAIN DASHBOARD HEADER
# =====================================================================

st.caption("DATAPULSE / QUALITY INTELLIGENCE")
st.title("Data Quality Dashboard")

st.markdown(
    "Monitor, analyse and understand your dataset quality."
)

if not phase2_available:
    st.info(
        "Phase 2 reports are not available yet. "
        "Phase 1 dashboard information is still displayed."
    )
elif classified is None:
    st.info(
        "The consolidated Phase 2 report is available. "
        "Run finding_classifier.py to enable classified "
        "recommendations and priority information."
    )

st.divider()


# =====================================================================
# PAGE 1: OVERVIEW
# =====================================================================

if selected_page == "Overview":

    st.subheader("Quality Overview")
    st.caption("A consolidated view of the current dataset.")

    col1, col2, col3, col4 = st.columns(4)

    col1.metric("Total Records", f"{total_records:,}")
    col2.metric("Total Columns", f"{total_columns:,}")
    col3.metric(
        "Completeness",
        f"{safe_number(overall_completeness):.2f}%"
    )
    col4.metric("Missing Values", f"{total_missing:,}")

    st.divider()

    col1, col2, col3 = st.columns(3)

    col1.metric("Exact Duplicate Groups", f"{duplicate_groups:,}")
    col2.metric("Validation Checks", f"{len(validation_rows):,}")
    col3.metric(
        "Consolidated Findings",
        f"{len(dashboard_findings):,}"
    )

    if phase2_available:

        st.divider()
        st.subheader("Phase 2 Quality Intelligence")

        p1, p2, p3, p4 = st.columns(4)

        p1.metric(
            "High Severity",
            int(safe_number(severity_counts.get("high", 0)))
        )
        p2.metric(
            "Medium Severity",
            int(safe_number(severity_counts.get("medium", 0)))
        )
        p3.metric(
            "Low Severity",
            int(safe_number(severity_counts.get("low", 0)))
        )
        p4.metric(
            "Overlap Groups",
            int(safe_number(
                classified_summary.get("overlap_group_count", 0)
            ))
        )

    st.divider()

    left, right = st.columns(2)

    with left:

        st.subheader("Dataset Completeness")

        fig = go.Figure(
            data=[
                go.Pie(
                    labels=["Complete", "Missing"],
                    values=[
                        safe_number(overall_completeness),
                        safe_number(overall_missing)
                    ],
                    hole=0.68,
                    marker=dict(colors=["#16A34A", "#F59E0B"]),
                    textinfo="label+percent"
                )
            ]
        )

        fig.update_layout(
            template="plotly_dark",
            height=350,
            margin=dict(t=20, b=20, l=10, r=10)
        )

        st.plotly_chart(fig, use_container_width=True)

    with right:

        st.subheader("Validation Summary")

        checks_with_findings = (
            int((validation_df["Affected Records"] > 0).sum())
            if not validation_df.empty
            else 0
        )

        checks_without_findings = (
            len(validation_df) - checks_with_findings
        )

        fig = go.Figure(
            data=[
                go.Pie(
                    labels=[
                        "Checks with findings",
                        "Checks without findings"
                    ],
                    values=[
                        checks_with_findings,
                        checks_without_findings
                    ],
                    hole=0.68,
                    marker=dict(colors=["#F59E0B", "#16A34A"]),
                    textinfo="label+value"
                )
            ]
        )

        fig.update_layout(
            template="plotly_dark",
            height=350,
            margin=dict(t=20, b=20, l=10, r=10)
        )

        st.plotly_chart(fig, use_container_width=True)

    if phase2_available:

        st.divider()
        st.subheader("Findings by Severity")

        fig = px.bar(
            severity_chart_df,
            x="Severity",
            y="Findings",
            text="Findings",
            template="plotly_dark",
            category_orders={
                "Severity": [
                    "High",
                    "Medium",
                    "Low",
                    "Unclassified"
                ]
            }
        )

        fig.update_layout(height=350)
        st.plotly_chart(fig, use_container_width=True)

    st.divider()
    st.subheader("Columns Requiring Attention")

    if not completeness_df.empty:

        attention_df = completeness_df[
            completeness_df["Missing Values"] > 0
        ].sort_values("Missing Values", ascending=False)

        if not attention_df.empty:
            st.dataframe(
                attention_df,
                use_container_width=True,
                hide_index=True
            )
        else:
            st.success(
                "No missing values detected in the profiled columns."
            )


# =====================================================================
# PAGE 2: COMPLETENESS ANALYSIS
# =====================================================================

elif selected_page == "Completeness Analysis":

    st.subheader("Completeness Analysis")
    st.caption("Detailed missing-value and completeness analysis.")

    col1, col2, col3 = st.columns(3)

    col1.metric("Total Missing Values", f"{total_missing:,}")
    col2.metric(
        "Missing Percentage",
        f"{safe_number(overall_missing):.4f}%"
    )
    col3.metric(
        "Overall Completeness",
        f"{safe_number(overall_completeness):.4f}%"
    )

    st.divider()

    if not completeness_df.empty:

        missing_columns = completeness_df[
            completeness_df["Missing Values"] > 0
        ].sort_values("Missing Values", ascending=False)

        st.subheader("Missing Values by Column")

        if not missing_columns.empty:

            fig = px.bar(
                missing_columns,
                x="Column",
                y="Missing Values",
                color="Missing Percentage",
                text="Missing Values",
                color_continuous_scale="YlOrRd",
                template="plotly_dark"
            )

            fig.update_layout(
                height=400,
                xaxis_title="Dataset Column",
                yaxis_title="Missing Records"
            )

            st.plotly_chart(fig, use_container_width=True)

        else:
            st.success("All profiled dataset columns are complete.")

        st.divider()
        st.subheader("Column Completeness Percentage")

        fig = px.bar(
            completeness_df,
            x="Column",
            y="Completeness Percentage",
            color="Completeness Percentage",
            color_continuous_scale="RdYlGn",
            template="plotly_dark"
        )

        fig.update_layout(
            height=450,
            xaxis_tickangle=-45,
            yaxis_range=[0, 100]
        )

        st.plotly_chart(fig, use_container_width=True)

        st.divider()
        st.subheader("Detailed Completeness Report")

        st.dataframe(
            completeness_df,
            use_container_width=True,
            hide_index=True
        )

    else:
        st.warning("Completeness details are not available.")


# =====================================================================
# PAGE 3: VALIDATION ANALYSIS
# =====================================================================

elif selected_page == "Validation Analysis":

    st.subheader("Validation Analysis")
    st.caption(
        "Results from the implemented DataPulse validation rules."
    )

    if not validation_df.empty:

        checks_performed = len(validation_df)

        checks_with_findings = int(
            (validation_df["Affected Records"] > 0).sum()
        )

        checks_without_findings = (
            checks_performed - checks_with_findings
        )

        col1, col2, col3 = st.columns(3)

        col1.metric("Checks Performed", checks_performed)
        col2.metric("Checks With Findings", checks_with_findings)
        col3.metric("Checks Without Findings", checks_without_findings)

        st.divider()
        st.subheader("Affected Records by Validation Rule")

        chart_df = validation_df.sort_values(
            "Affected Records",
            ascending=True
        )

        fig = px.bar(
            chart_df,
            x="Affected Records",
            y="Validation Check",
            orientation="h",
            color="Affected Percentage",
            color_continuous_scale="YlOrRd",
            template="plotly_dark",
            hover_data=["Affected Percentage", "Status"]
        )

        fig.update_layout(
            height=600,
            xaxis_title="Affected Records",
            yaxis_title="Validation Rule"
        )

        st.plotly_chart(fig, use_container_width=True)

        st.divider()
        st.subheader("Validation Results")

        st.dataframe(
            validation_df.sort_values(
                "Affected Records",
                ascending=False
            ),
            use_container_width=True,
            hide_index=True
        )

    else:
        st.warning("No validation results are available.")


# =====================================================================
# PAGE 4: QUALITY FINDINGS
# =====================================================================

elif selected_page == "Quality Findings":

    st.subheader("Quality Findings")
    st.caption("Consolidated findings generated by DataPulse.")

    if not findings_df.empty:

        st.metric("Total Findings", len(findings_df))

        st.divider()
        st.subheader("Findings by Category")

        fig = px.bar(
            category_chart_df,
            x="Category",
            y="Findings",
            color="Category",
            text="Findings",
            template="plotly_dark"
        )

        fig.update_layout(height=350)
        st.plotly_chart(fig, use_container_width=True)

        st.subheader("Findings by Severity")

        fig = px.bar(
            severity_chart_df,
            x="Severity",
            y="Findings",
            color="Severity",
            text="Findings",
            template="plotly_dark"
        )

        fig.update_layout(height=350)
        st.plotly_chart(fig, use_container_width=True)

        st.divider()
        st.subheader("Detailed Findings")

        filter_col1, filter_col2 = st.columns(2)

        with filter_col1:

            available_categories = sorted(
                findings_df["Category"]
                .dropna()
                .astype(str)
                .unique()
                .tolist()
            )

            selected_category = st.selectbox(
                "Filter by category",
                ["All Categories"] + available_categories
            )

        with filter_col2:

            selected_severity = st.selectbox(
                "Filter by severity",
                [
                    "All Severities",
                    "High",
                    "Medium",
                    "Low",
                    "Unclassified"
                ]
            )

        filtered_df = findings_df.copy()

        if selected_category != "All Categories":
            filtered_df = filtered_df[
                filtered_df["Category"].astype(str)
                == selected_category
            ]

        if selected_severity != "All Severities":
            filtered_df = filtered_df[
                filtered_df["Severity"].astype(str).str.lower()
                == selected_severity.lower()
            ]

        display_columns = [
            "Finding ID",
            "Category",
            "Issue",
            "Severity",
            "Affected Records",
            "Affected Percentage",
            "Status"
        ]

        st.dataframe(
            filtered_df[display_columns],
            use_container_width=True,
            hide_index=True
        )

        st.caption(
            "Finding counts can overlap. They must not be summed "
            "to calculate unique affected records."
        )

    else:
        st.success(
            "No consolidated findings are currently available."
        )


# =====================================================================
# PAGE 5: FINDING INTELLIGENCE
# =====================================================================

elif selected_page == "Finding Intelligence":

    st.subheader("Finding Intelligence")

    st.caption(
        "Classification, prioritisation and investigation guidance "
        "for the consolidated DataPulse findings."
    )

    if classified is None or not classified_findings:

        st.warning(
            "The classified quality report is not available. "
            "Run the finding classifier to enable this page."
        )

        st.code(
            "python .\\src\\finding_classifier.py",
            language="powershell"
        )

    else:

        total_classified = len(classified_findings)

        high_count = int(
            safe_number(severity_counts.get("high", 0))
        )

        medium_count = int(
            safe_number(severity_counts.get("medium", 0))
        )

        low_count = int(
            safe_number(severity_counts.get("low", 0))
        )

        overlap_count = int(
            safe_number(
                classified_summary.get("overlap_group_count", 0)
            )
        )

        metric1, metric2, metric3, metric4 = st.columns(4)

        metric1.metric("Classified Findings", total_classified)
        metric2.metric("High Priority", high_count)
        metric3.metric("Medium Priority", medium_count)
        metric4.metric("Overlap Groups", overlap_count)

        st.divider()

        left, right = st.columns(2)

        with left:

            st.subheader("Category Distribution")

            fig = px.bar(
                category_chart_df,
                x="Category",
                y="Findings",
                color="Category",
                text="Findings",
                template="plotly_dark"
            )

            fig.update_layout(
                height=370,
                xaxis_title="Quality Dimension",
                yaxis_title="Number of Findings"
            )

            st.plotly_chart(fig, use_container_width=True)

        with right:

            st.subheader("Severity Distribution")

            nonzero_severity_df = severity_chart_df[
                severity_chart_df["Findings"] > 0
            ]

            fig = px.pie(
                nonzero_severity_df,
                names="Severity",
                values="Findings",
                hole=0.58,
                template="plotly_dark"
            )

            fig.update_layout(
                height=370,
                margin=dict(t=20, b=20, l=10, r=10)
            )

            st.plotly_chart(fig, use_container_width=True)

        st.divider()
        st.subheader("Prioritised Finding Register")

        filter1, filter2, filter3 = st.columns(3)

        with filter1:

            category_options = [
                "All Categories"
            ] + sorted(
                findings_df["Category"]
                .dropna()
                .astype(str)
                .unique()
                .tolist()
            )

            category_filter = st.selectbox(
                "Quality category",
                category_options,
                key="intelligence_category"
            )

        with filter2:

            severity_filter = st.selectbox(
                "Severity",
                [
                    "All Severities",
                    "High",
                    "Medium",
                    "Low",
                    "Unclassified"
                ],
                key="intelligence_severity"
            )

        with filter3:

            overlap_filter = st.selectbox(
                "Overlap status",
                [
                    "All Findings",
                    "Overlapping Findings",
                    "Non-overlapping Findings"
                ],
                key="intelligence_overlap"
            )

        filtered_findings = findings_df.copy()

        if category_filter != "All Categories":
            filtered_findings = filtered_findings[
                filtered_findings["Category"].astype(str)
                == category_filter
            ]

        if severity_filter != "All Severities":
            filtered_findings = filtered_findings[
                filtered_findings["Severity"].astype(str).str.lower()
                == severity_filter.lower()
            ]

        if overlap_filter == "Overlapping Findings":
            filtered_findings = filtered_findings[
                filtered_findings["Overlap Detected"] == True
            ]

        elif overlap_filter == "Non-overlapping Findings":
            filtered_findings = filtered_findings[
                filtered_findings["Overlap Detected"] == False
            ]

        if "Priority Rank" in filtered_findings.columns:
            filtered_findings = filtered_findings.sort_values(
                "Priority Rank",
                na_position="last"
            )

        register_columns = [
            "Finding ID",
            "Category",
            "Issue",
            "Severity",
            "Priority Rank",
            "Affected Records",
            "Affected Percentage",
            "Overlap Detected"
        ]

        st.dataframe(
            filtered_findings[register_columns],
            use_container_width=True,
            hide_index=True
        )

        st.caption(
            "Priority rank is an ordering aid. Original severity "
            "values have not been changed."
        )

        st.divider()
        st.subheader("Investigation Recommendations")

        if not filtered_findings.empty:

            finding_options = {
                f"{row['Finding ID']} | {row['Issue']}": row
                for _, row in filtered_findings.iterrows()
            }

            selected_finding_label = st.selectbox(
                "Select a finding to inspect",
                list(finding_options.keys()),
                key="selected_finding_detail"
            )

            selected_finding = finding_options[
                selected_finding_label
            ]

            detail1, detail2, detail3 = st.columns(3)

            detail1.metric(
                "Severity",
                str(selected_finding["Severity"]).title()
            )

            detail2.metric(
                "Affected Records",
                format_count(selected_finding["Affected Records"])
            )

            detail3.metric(
                "Affected Percentage",
                f"{safe_number(selected_finding['Affected Percentage']):.4f}%"
            )

            st.markdown(
                f"**Category:** {selected_finding['Category']}"
            )

            st.markdown(
                f"**Issue:** {selected_finding['Issue']}"
            )

            st.markdown("**Recommended investigation:**")

            st.info(selected_finding["Recommendation"])

            st.caption(
                "This recommendation supports investigation. "
                "It does not confirm that the records are defective."
            )

            if selected_finding["Overlap Detected"]:
                st.warning(
                    "This finding belongs to an overlap group. "
                    "Do not add its affected-record count to another "
                    "finding in the same group when calculating "
                    "unique affected records."
                )

        else:
            st.info("No findings match the selected filters.")

        st.divider()
        st.subheader("Overlapping Findings")

        overlapping_df = findings_df[
            findings_df["Overlap Detected"] == True
        ]

        if not overlapping_df.empty:

            st.warning(
                "Some findings refer to the same underlying comparison. "
                "Their affected-record counts must not be added together."
            )

            st.dataframe(
                overlapping_df[
                    [
                        "Finding ID",
                        "Issue",
                        "Affected Records",
                        "Overlap Group",
                        "Source Report"
                    ]
                ],
                use_container_width=True,
                hide_index=True
            )

        else:
            st.success("No overlap groups were identified.")

        st.divider()
        st.subheader("Categorical Integrity Analysis")

        categorical_results = safe_dict(
            categorical_analysis.get("results")
        )

        categorical_metric1, categorical_metric2 = st.columns(2)

        categorical_metric1.metric(
            "Columns Analysed",
            int(safe_number(
                categorical_analysis.get("columns_analysed", 0)
            ))
        )

        categorical_metric2.metric(
            "Columns With Findings",
            int(safe_number(
                categorical_analysis.get("columns_with_findings", 0)
            ))
        )

        if categorical_results:

            categorical_rows = []

            for column_name, result in categorical_results.items():

                if not isinstance(result, dict):
                    continue

                categorical_rows.append({
                    "Column": column_name,
                    "Allowed Values": ", ".join(
                        map(
                            str,
                            safe_list(result.get("allowed_values"))
                        )
                    ),
                    "Valid Records": result.get("valid_records", 0),
                    "Invalid Records": result.get("invalid_records", 0),
                    "Null Records": result.get("null_records", 0),
                    "Status": result.get("status", "Not specified")
                })

            st.dataframe(
                pd.DataFrame(categorical_rows),
                use_container_width=True,
                hide_index=True
            )

        else:
            st.info("Categorical integrity details are unavailable.")

        st.divider()
        st.subheader("Statistical Anomaly Analysis")

        statistical_results = safe_dict(
            statistical_analysis.get("results")
        )

        statistical_metric1, statistical_metric2 = st.columns(2)

        statistical_metric1.metric(
            "Numeric Columns Analysed",
            int(safe_number(
                statistical_analysis.get("columns_analysed", 0)
            ))
        )

        statistical_metric2.metric(
            "Columns With Outlier Candidates",
            int(safe_number(
                statistical_analysis.get(
                    "columns_with_outlier_candidates", 0
                )
            ))
        )

        if statistical_results:

            statistical_rows = []

            for column_name, result in statistical_results.items():

                if not isinstance(result, dict):
                    continue

                statistical_rows.append({
                    "Column": column_name,
                    "Q1": result.get("q1"),
                    "Q3": result.get("q3"),
                    "IQR": result.get("iqr"),
                    "Lower Fence": result.get("lower_fence"),
                    "Upper Fence": result.get("upper_fence"),
                    "Lower Outliers": result.get("lower_outliers", 0),
                    "Upper Outliers": result.get("upper_outliers", 0),
                    "Outlier Candidates": result.get(
                        "total_outlier_candidates", 0
                    ),
                    "Outlier Percentage": result.get(
                        "outlier_percentage", 0
                    )
                })

            statistical_df = pd.DataFrame(statistical_rows)

            st.dataframe(
                statistical_df,
                use_container_width=True,
                hide_index=True
            )

            fig = px.bar(
                statistical_df.sort_values(
                    "Outlier Candidates",
                    ascending=True
                ),
                x="Outlier Candidates",
                y="Column",
                orientation="h",
                text="Outlier Candidates",
                template="plotly_dark"
            )

            fig.update_layout(
                height=400,
                xaxis_title="Outlier Candidate Records",
                yaxis_title="Numeric Column"
            )

            st.plotly_chart(fig, use_container_width=True)

            st.warning(
                "IQR outliers are statistical investigation candidates, "
                "not automatically confirmed data defects. The tips "
                "column has a zero-heavy distribution, so its IQR "
                "outlier count requires particular care."
            )

        else:
            st.info("Statistical anomaly details are unavailable.")

        st.divider()
        st.subheader("Quality Score Status")

        quality_score = safe_dict(
            classified.get("quality_score")
        )

        score_reason = quality_score.get(
            "reason",
            "A defensible scoring methodology has not yet been established."
        )

        if quality_score.get("overall") is None:
            st.info(
                "Overall quality score: Pending evaluation. "
                "DataPulse does not display an invented score."
            )
        else:
            st.metric(
                "Overall Quality Score",
                quality_score.get("overall")
            )

        st.caption(str(score_reason))


# =====================================================================
# PAGE 6: DATASET PROFILE
# =====================================================================

elif selected_page == "Dataset Profile":

    st.subheader("Dataset Profile")

    st.caption(
        "Dataset metadata, original schema and numerical statistics."
    )

    col1, col2, col3 = st.columns(3)

    col1.metric("Dataset Records", f"{total_records:,}")
    col2.metric("Dataset Columns", total_columns)
    col3.metric("Total Dataset Cells", f"{total_cells:,}")

    st.divider()
    st.subheader("Dataset Schema")

    column_types = safe_dict(
        profile.get("column_types")
    )

    schema_df = pd.DataFrame([
        {
            "Column Name": column,
            "Data Type": data_type
        }
        for column, data_type in column_types.items()
    ])

    st.dataframe(
        schema_df,
        use_container_width=True,
        hide_index=True
    )

    st.divider()
    st.subheader("Numerical Summary")

    numeric_summary = safe_list(
        profile.get("numeric_summary")
    )

    if numeric_summary:

        numeric_df = pd.DataFrame(numeric_summary)

        st.dataframe(
            numeric_df,
            use_container_width=True,
            hide_index=True
        )

    else:
        st.info("Numerical summary is not available.")

    st.divider()
    st.subheader("Exact Duplicate Analysis")

    col1, col2, col3 = st.columns(3)

    col1.metric("Distinct Records", f"{distinct_records:,}")
    col2.metric("Duplicate Groups", f"{duplicate_groups:,}")
    col3.metric(
        "Duplicate Percentage",
        f"{safe_number(duplicate_percentage):.4f}%"
    )

    # Composite-key repetitions are separate from exact duplicates.
    composite_key_analysis = safe_dict(
        consolidated.get("composite_key_analysis")
    )

    if composite_key_analysis:

        st.divider()
        st.subheader("Composite-Key Uniqueness Analysis")

        key1, key2, key3 = st.columns(3)

        key1.metric(
            "Repeated Key Groups",
            format_count(
                composite_key_analysis.get("duplicate_key_groups", 0)
            )
        )

        key2.metric(
            "Records in Repeated Groups",
            format_count(
                composite_key_analysis.get(
                    "records_in_duplicate_key_groups", 0
                )
            )
        )

        key3.metric(
            "Duplicate Excess Records",
            format_count(
                composite_key_analysis.get("duplicate_excess_records", 0)
            )
        )

        st.caption(
            "Repeated composite keys are potential duplicate candidates. "
            "They are not automatically confirmed duplicate records."
        )


# =====================================================================
# 15. DASHBOARD FOOTER
# =====================================================================

st.divider()

st.markdown(
    "**DataPulse** — Intelligent Big Data Quality Monitoring Platform"
)

st.caption(
    "Powered by Python, Apache Spark, Streamlit and Plotly"
)
