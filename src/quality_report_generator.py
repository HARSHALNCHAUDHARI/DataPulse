
# ============================================================
# DataPulse - Quality Report Generator
# Phase 1: Four-Dimension Quality Report Integration
# ============================================================

import json
from pathlib import Path

from spark_session import get_spark_session
from data_validator import validate_dataframe


# ------------------------------------------------------------
# 1. Define project paths
# ------------------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parent.parent

PROFILE_PATH = PROJECT_ROOT / "reports" / "data_profile.json"

DUPLICATE_REPORT_PATH = (
    PROJECT_ROOT / "reports" / "duplicate_analysis_report.json"
)

QUALITY_REPORT_PATH = (
    PROJECT_ROOT / "reports" / "data_quality_report.json"
)

DATA_PATH = (
    PROJECT_ROOT
    / "data"
    / "raw"
    / "fhvhv_tripdata_2026-10.parquet"
)


# ------------------------------------------------------------
# 2. Load existing JSON reports
# ------------------------------------------------------------

def load_json_report(file_path):
    """Load an existing JSON report."""

    # Ensure that the requested report exists.
    if not file_path.exists():
        raise FileNotFoundError(
            f"Report not found: {file_path}"
        )

    # Read and return the JSON content.
    with open(file_path, "r", encoding="utf-8") as file:
        return json.load(file)


def load_profile_report():
    """Load dataset profiling results."""

    return load_json_report(PROFILE_PATH)


def load_duplicate_report():
    """Load and verify duplicate analysis results."""

    duplicate_data = load_json_report(DUPLICATE_REPORT_PATH)

    # Do not integrate incomplete duplicate analysis.
    if duplicate_data.get("analysis_status") != "completed":
        raise ValueError(
            "Duplicate analysis is not marked as completed."
        )

    return duplicate_data


# ------------------------------------------------------------
# 3. Analyse missing values and completeness
# ------------------------------------------------------------

def analyse_missing_values(profile_data):
    """Extract completeness metrics and generate findings."""

    # Read detailed completeness results from the profiler.
    completeness_data = profile_data["completeness"]

    missing_summary = completeness_data["missing_value_summary"]

    findings = []

    # Generate findings for columns containing missing values.
    for column, details in missing_summary.items():

        missing_count = details["missing_count"]
        missing_percentage = details["missing_percentage"]

        # Skip columns without missing values.
        if missing_count == 0:
            continue

        # Assign severity according to missing percentage.
        if missing_percentage >= 20:
            severity = "high"
        elif missing_percentage >= 5:
            severity = "medium"
        else:
            severity = "low"

        findings.append({
            "category": "completeness",
            "column": column,
            "issue": "Missing values detected",
            "affected_records": missing_count,
            "affected_percentage": missing_percentage,
            "severity": severity,
            "status": "requires_investigation"
        })

    return completeness_data, findings


# ------------------------------------------------------------
# 4. Categorise validation checks
# ------------------------------------------------------------

def get_validation_category(check_name):
    """Assign each validation check to its quality dimension."""

    category_mapping = {

        # Validity checks.
        "Negative trip distance": "validity",
        "Zero trip distance": "validity",
        "Negative trip duration": "validity",
        "Zero trip duration": "validity",
        "Negative passenger fare": "validity",
        "Negative driver payment": "validity",
        "Trip duration exceeds 2 hours": "validity",

        # Consistency checks.
        "Drop-off before pickup": "consistency",
        "Pickup before request": "consistency",
        "Pickup before on-scene time": "consistency",
        "Drop-off before on-scene time": "consistency",
        "Duration mismatch above 5 minutes": "consistency",

        # Completeness check.
        "Missing timestamps for duration comparison": "completeness"
    }

    # Raise an error if a new check has not been categorised.
    if check_name not in category_mapping:
        raise ValueError(
            f"Unclassified validation check: {check_name}"
        )

    return category_mapping[check_name]


# ------------------------------------------------------------
# 5. Convert validation results into report findings
# ------------------------------------------------------------

def create_validation_findings(validation_results):
    """Convert positive validation results into findings."""

    findings = []

    # Process every validation check returned by the validator.
    for check_name, result in validation_results.items():

        affected_records = result["affected_records"]
        affected_percentage = result["affected_percentage"]

        # Identify the quality dimension.
        category = get_validation_category(check_name)

        # Do not create an issue when no records are affected.
        if affected_records == 0:
            continue

        # Assign severity using the affected-record percentage.
        if affected_percentage >= 5:
            severity = "high"
        elif affected_percentage >= 1:
            severity = "medium"
        else:
            severity = "low"

        findings.append({
            "category": category,
            "column": None,
            "issue": check_name,
            "affected_records": affected_records,
            "affected_percentage": affected_percentage,
            "severity": severity,
            "status": "requires_investigation"
        })

    return findings


# ------------------------------------------------------------
# 6. Analyse uniqueness using duplicate report
# ------------------------------------------------------------

def analyse_uniqueness(duplicate_data, total_rows):
    """Prepare uniqueness metrics and findings."""

    # Read duplicate analysis metrics.
    analysed_records = duplicate_data["total_records"]

    # Ensure both reports describe the same dataset.
    if analysed_records != total_rows:
        raise ValueError(
            "Record count mismatch between profiling and "
            "duplicate analysis reports. Rerun both analyses "
            "on the same dataset."
        )

    duplicate_groups = duplicate_data["duplicate_groups"]

    duplicate_records = duplicate_data[
        "duplicate_excess_records"
    ]

    distinct_records = duplicate_data["distinct_records"]

    duplicate_percentage = duplicate_data[
        "duplicate_percentage"
    ]

    # Calculate percentage of unique records.
    unique_percentage = (
        distinct_records / total_rows * 100
        if total_rows > 0 else 0
    )

    # Prepare uniqueness summary.
    uniqueness_summary = {
        "records_analysed": analysed_records,
        "distinct_records": distinct_records,
        "duplicate_groups": duplicate_groups,
        "duplicate_excess_records": duplicate_records,
        "duplicate_percentage": duplicate_percentage,
        "unique_percentage": round(unique_percentage, 4),
        "analysis_method": duplicate_data["analysis_method"],
        "analysis_status": duplicate_data["analysis_status"]
    }

    findings = []

    # Create a finding only if duplicate records exist.
    if duplicate_records > 0:

        findings.append({
            "category": "uniqueness",
            "column": None,
            "issue": "Exact duplicate records detected",
            "affected_records": duplicate_records,
            "affected_percentage": duplicate_percentage,
            "severity": "high" if duplicate_percentage >= 5 else "low",
            "status": "requires_investigation"
        })

    return uniqueness_summary, findings


# ------------------------------------------------------------
# 7. Run all validation checks
# ------------------------------------------------------------

def run_validation_checks(total_rows):
    """Run the existing Spark validation module."""

    print("\nRunning all dataset validation checks...")

    # Ensure that the original dataset exists.
    if not DATA_PATH.exists():
        raise FileNotFoundError(
            f"Dataset not found: {DATA_PATH}"
        )

    # Create Spark session.
    spark = get_spark_session()

    try:
        # Read the original Parquet dataset.
        df = spark.read.parquet(str(DATA_PATH))

        # Reuse the existing validation implementation.
        validation_results = validate_dataframe(
            df,
            total_rows=total_rows,
            show_samples=False
        )

        # Verify that all 13 expected checks are returned.
        if len(validation_results) != 13:
            raise RuntimeError(
                "Expected 13 validation checks, but received "
                f"{len(validation_results)}."
            )

        # Verify that every check has a valid category.
        for check_name in validation_results:
            get_validation_category(check_name)

        print(
            f"Validation checks completed: "
            f"{len(validation_results)}"
        )

        return validation_results

    finally:
        # Release Spark resources even if validation fails.
        spark.stop()


# ------------------------------------------------------------
# 8. Generate consolidated quality report
# ------------------------------------------------------------

def generate_quality_report():

    print("\n========== DATAPULSE QUALITY REPORT ==========")

    # Load dataset profiling results.
    profile_data = load_profile_report()

    # Load completed duplicate analysis results.
    duplicate_data = load_duplicate_report()

    # Read total record count from profiling report.
    total_rows = profile_data["total_rows"]

    # --------------------------------------------------------
    # Run validation BEFORE accessing validation_results.
    # This fixes the UnboundLocalError.
    # --------------------------------------------------------

    validation_results = run_validation_checks(total_rows)

    # Convert validation results into structured findings.
    validation_findings = create_validation_findings(
        validation_results
    )

    # --------------------------------------------------------
    # Analyse completeness.
    # --------------------------------------------------------

    completeness_data, completeness_findings = (
        analyse_missing_values(profile_data)
    )

    # Extract completeness-related validation checks.
    completeness_checks = {
        name: result
        for name, result in validation_results.items()
        if get_validation_category(name) == "completeness"
    }

    # Count completeness checks that found affected records.
    completeness_validation_findings_count = sum(
        1
        for result in completeness_checks.values()
        if result["affected_records"] > 0
    )

    # --------------------------------------------------------
    # Analyse uniqueness.
    # --------------------------------------------------------

    uniqueness_summary, uniqueness_findings = (
        analyse_uniqueness(
            duplicate_data,
            total_rows
        )
    )

    # --------------------------------------------------------
    # Calculate validity and consistency statistics.
    # --------------------------------------------------------

    validity_checks = {
        name: result
        for name, result in validation_results.items()
        if get_validation_category(name) == "validity"
    }

    consistency_checks = {
        name: result
        for name, result in validation_results.items()
        if get_validation_category(name) == "consistency"
    }

    # Count validity checks with affected records.
    validity_findings_count = sum(
        1
        for result in validity_checks.values()
        if result["affected_records"] > 0
    )

    # Count consistency checks with affected records.
    consistency_findings_count = sum(
        1
        for result in consistency_checks.values()
        if result["affected_records"] > 0
    )

    # --------------------------------------------------------
    # Combine findings from all four dimensions.
    # --------------------------------------------------------

    # Keep all findings, including validation findings.
    all_findings = (
        completeness_findings
        + uniqueness_findings
        + validation_findings
    )

    # --------------------------------------------------------
    # Prepare consolidated quality report.
    # --------------------------------------------------------

    quality_report = {

        "dataset": {
            "name": profile_data["dataset_name"],
            "total_records": total_rows,
            "total_columns": profile_data["total_columns"]
        },

        "column_types": profile_data["column_types"],

        "quality_dimensions": {

            # Completeness metrics from the profiler and validator.
            "completeness": {
                "columns_analysed": profile_data["total_columns"],
                "columns_with_missing_values": (
                    completeness_data["columns_with_missing_values"]
                ),
                "total_missing_values": (
                    completeness_data["total_missing_values"]
                ),
                "overall_missing_percentage": (
                    completeness_data["overall_missing_percentage"]
                ),
                "overall_completeness_percentage": (
                    completeness_data["overall_completeness_percentage"]
                ),
                "missing_value_summary": (
                    completeness_data["missing_value_summary"]
                ),
                "validation_checks_performed": len(
                    completeness_checks
                ),
                "validation_checks_with_findings": (
                    completeness_validation_findings_count
                )
            },

            # Exact duplicate analysis metrics.
            "uniqueness": uniqueness_summary,

            # Validity check statistics.
            "validity": {
                "checks_performed": len(validity_checks),
                "checks_with_findings": validity_findings_count
            },

            # Consistency check statistics.
            "consistency": {
                "checks_performed": len(consistency_checks),
                "checks_with_findings": consistency_findings_count
            }
        },

        # Preserve all 13 validation results, including zero counts.
        "validation_results": validation_results,

        # Store positive findings across all four dimensions.
        "findings": all_findings,

        # Do not invent a quality score without evaluation.
        "quality_score": {
            "overall": None,
            "status": "pending_evaluation",
            "reason": (
                "All four quality dimensions have been integrated. "
                "Scoring rules and evaluation against labelled "
                "ground truth are still required."
            )
        }
    }

    # --------------------------------------------------------
    # 9. Save consolidated JSON report.
    # --------------------------------------------------------

    # Create reports directory if it does not exist.
    QUALITY_REPORT_PATH.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    # Save report in readable JSON format.
    with open(
        QUALITY_REPORT_PATH,
        "w",
        encoding="utf-8"
    ) as file:

        json.dump(
            quality_report,
            file,
            indent=4
        )

    # --------------------------------------------------------
    # 10. Display final report summary.
    # --------------------------------------------------------

    print("\n========== REPORT SUMMARY ==========")

    print("Dataset:", profile_data["dataset_name"])

    print("Total records:", f"{total_rows:,}")

    print("Total columns:", profile_data["total_columns"])

    print("\nQuality dimensions:")

    print(
        "Completeness findings:",
        len(completeness_findings)
        + completeness_validation_findings_count
    )

    print(
        "Uniqueness findings:",
        len(uniqueness_findings)
    )

    print(
        "Validity findings:",
        validity_findings_count
    )

    print(
        "Consistency findings:",
        consistency_findings_count
    )

    print("\nValidation checks performed:", len(validation_results))

    print("Validation checks by category:")
    print("  Validity:", len(validity_checks))
    print("  Consistency:", len(consistency_checks))
    print("  Completeness:", len(completeness_checks))

    print("\nTotal findings:", len(all_findings))

    print(
        "Unique records:",
        f"{uniqueness_summary['distinct_records']:,}"
    )

    print(
        "Duplicate percentage:",
        f"{uniqueness_summary['duplicate_percentage']:.4f}%"
    )

    print("\nQuality report saved:", QUALITY_REPORT_PATH)

    print("Overall quality score: Pending evaluation")

    return quality_report


# ------------------------------------------------------------
# 11. Main program
# ------------------------------------------------------------

if __name__ == "__main__":

    generate_quality_report()
