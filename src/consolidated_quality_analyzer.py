
# ==============================================================
# DataPulse - Consolidated Quality Analyzer
# Phase 2 - Milestone 4
#
# Purpose:
# Combine existing Phase 1 and Phase 2 JSON reports into one
# consolidated quality report.
#
# Important:
# - Does not read or scan the original Parquet dataset.
# - Does not rerun Spark jobs.
# - Preserves source report measurements.
# - Correctly extracts nested composite-key results.
# - Preserves categorical and IQR analysis separately.
# - Does not classify statistical outliers as confirmed defects.
# - Identifies known overlapping findings.
# ==============================================================

import json
from pathlib import Path
from datetime import datetime, timezone


# --------------------------------------------------------------
# 1. PROJECT CONFIGURATION
# --------------------------------------------------------------

# Locate the DataPulse project root.
PROJECT_ROOT = Path(__file__).resolve().parent.parent

# Define the reports directory.
REPORT_DIR = PROJECT_ROOT / "reports"

# Define all source report paths.
REPORT_FILES = {
    "profile": REPORT_DIR / "data_profile.json",
    "duplicates": REPORT_DIR / "duplicate_analysis_report.json",
    "quality": REPORT_DIR / "data_quality_report.json",
    "advanced_quality": REPORT_DIR / "advanced_quality_report.json",
    "composite_keys": REPORT_DIR / "composite_key_analysis_report.json",
    "advanced_consistency": REPORT_DIR / "advanced_consistency_report.json"
}

# Define the consolidated output path.
OUTPUT_FILE = REPORT_DIR / "consolidated_quality_report.json"

# Expected categorical columns from the advanced analyzer.
EXPECTED_CATEGORICAL_COLUMNS = [
    "shared_request_flag",
    "shared_match_flag",
    "access_a_ride_flag",
    "wav_request_flag",
    "wav_match_flag"
]


# --------------------------------------------------------------
# 2. GENERAL HELPER FUNCTIONS
# --------------------------------------------------------------

def load_json_report(file_path):
    """Load an existing JSON report."""

    # Stop if a required source report is missing.
    if not file_path.exists():
        raise FileNotFoundError(
            f"Required report not found: {file_path}"
        )

    # Read and parse the JSON file.
    with open(file_path, "r", encoding="utf-8") as file:
        return json.load(file)


def save_json_report(report, output_path):
    """Save JSON safely using a temporary file."""

    # Ensure that the reports directory exists.
    output_path.parent.mkdir(parents=True, exist_ok=True)

    # Write to a temporary file first.
    temporary_path = output_path.with_suffix(".tmp")

    with open(temporary_path, "w", encoding="utf-8") as file:
        json.dump(report, file, indent=4, ensure_ascii=False)

    # Replace the final report only after writing succeeds.
    temporary_path.replace(output_path)


def calculate_percentage(count, total):
    """Calculate percentage using the dataset record count."""

    if total <= 0:
        return 0.0

    return round((count / total) * 100, 4)


def find_nested_section(data, possible_names):
    """
    Search nested JSON dictionaries for a section using
    any of the supplied possible names.
    """

    # Stop if the current value is not a dictionary.
    if not isinstance(data, dict):
        return None

    # Check the current dictionary before searching deeper.
    for name in possible_names:
        if name in data:
            return data[name]

    # Recursively inspect nested dictionaries.
    for value in data.values():
        if isinstance(value, dict):
            result = find_nested_section(value, possible_names)

            if result is not None:
                return result

    return None


def get_result_dictionary(section):
    """
    Extract per-column results from a section.

    Supports common structures such as:
    {
        "results": {...}
    }
    or a direct dictionary of column results.
    """

    if isinstance(section, dict):

        # Prefer the explicit results dictionary.
        results = section.get("results")

        if isinstance(results, dict):
            return results

        # Some reports store the results directly.
        return section

    if isinstance(section, list):

        # Convert a list of column result objects into a dictionary.
        converted = {}

        for index, item in enumerate(section):

            if isinstance(item, dict):

                column_name = (
                    item.get("column")
                    or item.get("column_name")
                    or f"column_{index + 1}"
                )

                converted[column_name] = item

        return converted

    return {}


# --------------------------------------------------------------
# 3. DATASET CONSISTENCY VALIDATION
# --------------------------------------------------------------

def validate_dataset_consistency(reports):
    """Verify that all reports refer to the same dataset size."""

    # Read the record count from the original profile report.
    total_records = reports["profile"].get("total_rows")

    if not total_records:
        raise ValueError(
            "Dataset record count is missing from the profile report."
        )

    # Validate duplicate analysis record count.
    duplicate_records = reports["duplicates"].get("total_records")

    if duplicate_records != total_records:
        raise ValueError(
            "Record count mismatch between profile and duplicate reports."
        )

    # Validate advanced consistency record count.
    consistency_records = (
        reports["advanced_consistency"]
        .get("dataset", {})
        .get("total_records")
    )

    if consistency_records != total_records:
        raise ValueError(
            "Record count mismatch in advanced consistency report."
        )

    # Validate advanced quality report when its count is available.
    advanced_records = (
        reports["advanced_quality"]
        .get("dataset", {})
        .get("total_records")
    )

    if advanced_records is not None and advanced_records != total_records:
        raise ValueError(
            "Record count mismatch in advanced quality report."
        )

    # Validate composite-key report record count.
    composite_records = (
        reports["composite_keys"]
        .get("dataset", {})
        .get("total_records")
    )

    if composite_records is not None and composite_records != total_records:
        raise ValueError(
            "Record count mismatch in composite-key report."
        )

    return total_records


# --------------------------------------------------------------
# 4. FINDING NORMALIZATION
# --------------------------------------------------------------

def create_finding(
    category,
    issue,
    affected_records,
    total_records,
    source_report,
    columns=None,
    severity="unclassified",
    status="requires_investigation",
    rule=None,
    interpretation=None
):
    """Create a common finding structure for the dashboard."""

    # Convert record count into an integer.
    affected_records = int(affected_records or 0)

    return {
        "category": category,
        "issue": issue,
        "columns": columns or [],
        "affected_records": affected_records,
        "affected_percentage": calculate_percentage(
            affected_records,
            total_records
        ),
        "severity": severity,
        "status": status,
        "source_report": source_report,
        "rule": rule,
        "interpretation": interpretation
    }


# --------------------------------------------------------------
# 5. PHASE 1 FINDINGS
# --------------------------------------------------------------

def collect_phase_one_findings(reports, total_records):
    """
    Collect completeness, uniqueness, validity and consistency
    findings already stored in the Phase 1 quality report.
    """

    findings = []

    quality_report = reports["quality"]

    # Preserve existing Phase 1 finding details.
    for item in quality_report.get("findings", []):

        affected = item.get("affected_records", 0)

        # Support both single-column and multi-column findings.
        columns = item.get("columns", [])

        if not columns and item.get("column"):
            columns = [item["column"]]

        findings.append(
            create_finding(
                category=item.get("category", "unclassified"),
                issue=item.get("issue", "Unnamed Phase 1 finding"),
                affected_records=affected,
                total_records=total_records,
                source_report="data_quality_report.json",
                columns=columns,
                severity=item.get("severity", "unclassified"),
                status=item.get(
                    "status",
                    "requires_investigation"
                ),
                rule=item.get("rule"),
                interpretation="Finding carried forward from Phase 1."
            )
        )

    return findings


# --------------------------------------------------------------
# 6. PHASE 2 ADVANCED CONSISTENCY FINDINGS
# --------------------------------------------------------------

def collect_consistency_findings(reports, total_records):
    """Collect the advanced consistency findings."""

    findings = []

    consistency_report = reports["advanced_consistency"]

    # Read the findings already classified by the analyzer.
    for item in consistency_report.get("findings", []):

        findings.append(
            create_finding(
                category="consistency",
                issue=item.get("issue", "Consistency finding"),
                affected_records=item.get("affected_records", 0),
                total_records=total_records,
                source_report="advanced_consistency_report.json",
                columns=item.get("columns", []),
                severity=item.get("severity", "unclassified"),
                status=item.get(
                    "status",
                    "requires_investigation"
                ),
                rule=item.get("rule"),
                interpretation=(
                    "Advanced consistency rule. "
                    "Business assumptions may require verification."
                )
            )
        )

    return findings


# --------------------------------------------------------------
# 7. PHASE 2 COMPOSITE-KEY FINDINGS
# --------------------------------------------------------------

def collect_composite_key_findings(reports, total_records):
    """
    Convert composite-key analysis into a potential uniqueness finding.

    Important:
    The source report nests the metrics inside:
    composite_key_analysis -> composite_key_analysis
    """

    report = reports["composite_keys"]

    # Correctly access the nested analysis section.
    composite_section = report.get(
        "composite_key_analysis",
        {}
    )

    # Read the key definition section.
    key_definition = composite_section.get(
        "key_definition",
        {}
    )

    # Read the actual key columns.
    key_columns = key_definition.get(
        "columns",
        []
    )

    # Extract duplicate-key metrics from the nested section.
    duplicate_groups = composite_section.get(
        "duplicate_key_groups",
        0
    )

    affected_records = composite_section.get(
        "records_in_duplicate_key_groups",
        0
    )

    excess_records = composite_section.get(
        "duplicate_excess_records",
        0
    )

    largest_group_size = composite_section.get(
        "largest_duplicate_group_size",
        0
    )

    affected_percentage = composite_section.get(
        "affected_records_percentage",
        0
    )

    excess_percentage = composite_section.get(
        "duplicate_excess_percentage",
        0
    )

    findings = []

    # Create a finding only when repeated key groups exist.
    if duplicate_groups > 0:

        findings.append(
            create_finding(
                category="uniqueness",
                issue="Repeated composite-key combinations detected",
                affected_records=affected_records,
                total_records=total_records,
                source_report="composite_key_analysis_report.json",
                columns=key_columns,
                severity="low",
                status="requires_investigation",
                rule=(
                    "Configured composite-key combinations "
                    "should be unique."
                ),
                interpretation=(
                    f"{duplicate_groups} repeated key groups were detected. "
                    f"{affected_records} records belong to these groups, "
                    f"with {excess_records} excess records. "
                    "These are potential duplicate candidates, not "
                    "confirmed duplicate records."
                )
            )
        )

    return {
        "duplicate_key_groups": duplicate_groups,
        "records_in_duplicate_key_groups": affected_records,
        "duplicate_excess_records": excess_records,
        "largest_duplicate_group_size": largest_group_size,
        "affected_records_percentage": affected_percentage,
        "duplicate_excess_percentage": excess_percentage,
        "key_columns": key_columns,
        "status": composite_section.get(
            "status",
            "not_available"
        ),
        "findings": findings
    }


# --------------------------------------------------------------
# 8. PHASE 2 ADVANCED QUALITY SUMMARY
# --------------------------------------------------------------

def collect_advanced_quality_summary(reports):
    """
    Preserve categorical integrity and statistical IQR results.

    These results are kept separate from normalized quality findings.
    Statistical outliers are investigation candidates, not confirmed
    defects.
    """

    report = reports["advanced_quality"]

    # Locate the categorical analysis section.
    categorical_section = find_nested_section(
        report,
        [
            "categorical_results",
            "categorical_analysis",
            "categorical_checks",
            "categorical_validations",
            "categorical_integrity"
        ]
    )

    # Locate the statistical anomaly section.
    statistical_section = find_nested_section(
        report,
        [
            "statistical_anomalies",
            "numeric_anomalies",
            "iqr_analysis",
            "statistical_analysis"
        ]
    )

    # Extract per-column results.
    categorical_results = get_result_dictionary(
        categorical_section
    )

    statistical_results = get_result_dictionary(
        statistical_section
    )

    # If categorical results are directly keyed by expected columns,
    # keep only those actual column entries.
    categorical_column_results = {
        column: categorical_results[column]
        for column in EXPECTED_CATEGORICAL_COLUMNS
        if column in categorical_results
    }

    # If the section uses a nested results dictionary, the helper
    # already extracts it. If no expected names were found, preserve
    # the extracted dictionary rather than discarding source data.
    if not categorical_column_results and categorical_results:
        categorical_column_results = categorical_results

    # Count analysed categorical columns.
    categorical_columns_analysed = len(categorical_column_results)

    # Count statistical columns using actual per-column results.
    statistical_columns_analysed = len(statistical_results)

    # Preserve explicit counts from the report when available.
    if isinstance(categorical_section, dict):

        categorical_columns_analysed = categorical_section.get(
            "columns_analysed",
            categorical_columns_analysed
        )

    if isinstance(statistical_section, dict):

        statistical_columns_analysed = statistical_section.get(
            "columns_analysed",
            statistical_columns_analysed
        )

    # Count categorical columns that contain findings.
    categorical_columns_with_findings = 0

    for details in categorical_column_results.values():

        if not isinstance(details, dict):
            continue

        invalid_count = details.get(
            "invalid_count",
            details.get("invalid_records", 0)
        )

        finding_count = details.get(
            "finding_count",
            details.get("affected_records", 0)
        )

        if invalid_count or finding_count:
            categorical_columns_with_findings += 1

    # Count numeric columns containing outlier candidates.
    statistical_columns_with_outliers = 0

    for details in statistical_results.values():

        if not isinstance(details, dict):
            continue

        outlier_count = details.get(
            "total_outlier_candidates",
            details.get("outlier_count", 0)
        )

        if outlier_count > 0:
            statistical_columns_with_outliers += 1

    # Preserve the original report interpretation.
    interpretation_note = report.get(
        "interpretation_note",
        "Statistical outliers are candidates for investigation, "
        "not automatically confirmed data defects."
    )

    return {
        "report_name": report.get(
            "report_name",
            "DataPulse Advanced Quality Report"
        ),
        "analysis_status": report.get(
            "analysis_status",
            "available"
        ),

        "categorical_analysis": {
            "columns_analysed": categorical_columns_analysed,
            "columns_with_findings": categorical_columns_with_findings,
            "results": categorical_column_results
        },

        "statistical_anomalies": {
            "columns_analysed": statistical_columns_analysed,
            "columns_with_outlier_candidates": (
                statistical_columns_with_outliers
            ),
            "results": statistical_results
        },

        "interpretation_note": interpretation_note
    }


# --------------------------------------------------------------
# 9. IDENTIFY OVERLAPPING FINDINGS
# --------------------------------------------------------------

def identify_overlaps(findings):
    """
    Mark known overlapping findings without removing them.

    Phase 1 duration mismatch and Phase 2 duration mismatch use
    the same 300-second / 5-minute comparison concept.
    Their counts must not be added as unique affected records.
    """

    duration_findings = []

    # Identify duration mismatch findings.
    for index, item in enumerate(findings):

        issue_text = item.get("issue", "").lower()

        if "duration mismatch" in issue_text:
            duration_findings.append(index)

        elif "trip duration versus timestamp duration" in issue_text:
            duration_findings.append(index)

    # Mark the related findings with a shared overlap identifier.
    if len(duration_findings) > 1:

        for index in duration_findings:

            findings[index]["overlap_group"] = (
                "duration_mismatch_300_seconds"
            )

            findings[index]["overlap_note"] = (
                "This finding overlaps the same duration comparison "
                "reported by another analysis module. Do not add "
                "the affected-record counts to calculate unique records."
            )

    return findings


# --------------------------------------------------------------
# 10. BUILD CONSOLIDATED SUMMARY
# --------------------------------------------------------------

def build_summary(findings, total_records):
    """Calculate finding counts by quality dimension and severity."""

    categories = [
        "completeness",
        "uniqueness",
        "validity",
        "consistency",
        "statistical_anomaly"
    ]

    severities = [
        "high",
        "medium",
        "low",
        "unclassified"
    ]

    category_summary = {}

    # Calculate finding count for each quality dimension.
    for category in categories:

        category_findings = [
            item for item in findings
            if item.get("category") == category
        ]

        category_summary[category] = {
            "finding_count": len(category_findings),
            "checks_or_issues_with_findings": len(category_findings)
        }

    # Calculate finding count for each severity.
    severity_summary = {
        severity: sum(
            1 for item in findings
            if item.get("severity") == severity
        )
        for severity in severities
    }

    return {
        "total_records": total_records,
        "total_findings": len(findings),
        "findings_by_category": category_summary,
        "findings_by_severity": severity_summary,
        "unique_affected_record_count": None,
        "unique_affected_record_note": (
            "Not calculated because findings may overlap. "
            "Summing individual finding counts would double-count "
            "records that violate multiple rules."
        )
    }


# --------------------------------------------------------------
# 11. GENERATE CONSOLIDATED REPORT
# --------------------------------------------------------------

def generate_consolidated_report():

    print("\n==============================================")
    print(" DATAPULSE - CONSOLIDATED QUALITY ANALYSIS")
    print("==============================================")

    # Load every source report.
    reports = {}

    for report_name, report_path in REPORT_FILES.items():

        print(f"Loading: {report_path.name}")

        reports[report_name] = load_json_report(report_path)

    # Verify that the reports refer to the same dataset.
    total_records = validate_dataset_consistency(reports)

    # Read dataset metadata from the original profile.
    profile = reports["profile"]

    dataset_metadata = {
        "name": profile.get(
            "dataset_name",
            "fhvhv_tripdata_2026-10.parquet"
        ),
        "total_records": total_records,
        "total_columns": profile.get("total_columns", 0),
        "total_cells": profile.get("total_cells", 0)
    }

    # Collect findings from Phase 1.
    phase_one_findings = collect_phase_one_findings(
        reports,
        total_records
    )

    # Collect advanced consistency findings.
    consistency_findings = collect_consistency_findings(
        reports,
        total_records
    )

    # Collect composite-key results.
    composite_key_summary = collect_composite_key_findings(
        reports,
        total_records
    )

    # Combine normalized findings.
    all_findings = (
        phase_one_findings
        + consistency_findings
        + composite_key_summary["findings"]
    )

    # Identify overlaps without deleting any source findings.
    all_findings = identify_overlaps(all_findings)

    # Build advanced categorical and statistical summary.
    advanced_quality_summary = collect_advanced_quality_summary(
        reports
    )

    # Calculate consolidated summary information.
    summary = build_summary(
        all_findings,
        total_records
    )

    # Create final consolidated report.
    consolidated_report = {
        "report_name": "DataPulse Consolidated Quality Report",
        "report_version": "1.1",
        "generated_at_utc": datetime.now(
            timezone.utc
        ).isoformat(),

        "phase": "Phase 2 - Milestone 4",

        "dataset": dataset_metadata,

        "analysis_method": {
            "approach": "JSON report integration",
            "original_dataset_rescanned": False,
            "spark_jobs_rerun": False,
            "source_reports_used": list(REPORT_FILES.keys())
        },

        "summary": summary,

        "advanced_quality_analysis": advanced_quality_summary,

        "composite_key_analysis": {
            key: value
            for key, value in composite_key_summary.items()
            if key != "findings"
        },

        "findings": all_findings,

        "quality_score": {
            "overall": None,
            "status": "pending_evaluation",
            "reason": (
                "A defensible quality score requires documented "
                "scoring rules, calibrated thresholds and validation. "
                "No numerical score has been invented."
            )
        },

        "interpretation_notes": [
            "Findings are not automatically confirmed data defects.",
            "Statistical outliers require contextual investigation.",
            "Composite-key repetitions are potential duplicate candidates.",
            "Business rules must be verified against official field definitions.",
            "Overlapping findings must not be summed as unique affected records.",
            "Individual finding percentages use total dataset records as denominator.",
            "IQR outlier candidates are preserved separately from normalized findings.",
            "A zero-heavy distribution can make IQR outlier counts unusually large."
        ],

        "analysis_status": "completed"
    }

    # Save the consolidated report.
    save_json_report(
        consolidated_report,
        OUTPUT_FILE
    )

    # Display the final summary.
    print("\n==============================================")
    print(" CONSOLIDATED ANALYSIS COMPLETED")
    print("==============================================")

    print("Dataset records:", f"{total_records:,}")
    print("Phase 1 findings:", len(phase_one_findings))
    print("Advanced consistency findings:", len(consistency_findings))

    print(
        "Composite-key findings:",
        len(composite_key_summary["findings"])
    )

    print("Total consolidated findings:", len(all_findings))

    print("\nComposite-key metrics:")
    print(
        "Duplicate key groups:",
        composite_key_summary["duplicate_key_groups"]
    )
    print(
        "Records in duplicate-key groups:",
        composite_key_summary["records_in_duplicate_key_groups"]
    )
    print(
        "Duplicate excess records:",
        composite_key_summary["duplicate_excess_records"]
    )

    print("\nAdvanced quality analysis:")

    categorical_summary = (
        advanced_quality_summary["categorical_analysis"]
    )

    statistical_summary = (
        advanced_quality_summary["statistical_anomalies"]
    )

    print(
        "Categorical columns analysed:",
        categorical_summary["columns_analysed"]
    )

    print(
        "Categorical columns with findings:",
        categorical_summary["columns_with_findings"]
    )

    print(
        "Statistical columns analysed:",
        statistical_summary["columns_analysed"]
    )

    print(
        "Statistical columns with outlier candidates:",
        statistical_summary["columns_with_outlier_candidates"]
    )

    print("\nFindings by severity:")

    for severity, count in summary["findings_by_severity"].items():
        print(f"{severity.title()}: {count}")

    print("\nReport saved:", OUTPUT_FILE)

    return consolidated_report


# --------------------------------------------------------------
# 12. MAIN PROGRAM
# --------------------------------------------------------------

if __name__ == "__main__":

    try:
        generate_consolidated_report()

    except Exception as error:

        print("\nCONSOLIDATED ANALYSIS FAILED")
        print("Reason:", str(error))

        raise
