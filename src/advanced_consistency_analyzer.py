
# ============================================================
# DataPulse - Advanced Consistency Analyzer
# Phase 2 - Milestone 3
#
# Purpose:
# Analyse logical relationships between multiple dataset
# columns and identify records requiring investigation.
#
# Important:
# Findings are investigation candidates, not confirmed defects.
# Severity indicates investigation priority only.
# ============================================================

import json
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import functions as F

from spark_session import get_spark_session


# ------------------------------------------------------------
# 1. Project configuration
# ------------------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parent.parent

DATA_PATH = (
    PROJECT_ROOT
    / "data"
    / "raw"
    / "fhvhv_tripdata_2026-10.parquet"
)

REPORT_PATH = (
    PROJECT_ROOT
    / "reports"
    / "advanced_consistency_report.json"
)

# Difference tolerance for comparing trip_time with
# timestamp-derived duration.
DURATION_TOLERANCE_SECONDS = 300


# ------------------------------------------------------------
# 2. Required columns
# ------------------------------------------------------------

REQUIRED_COLUMNS = [
    "request_datetime",
    "on_scene_datetime",
    "pickup_datetime",
    "dropoff_datetime",
    "trip_time",
    "trip_miles",
    "wav_request_flag",
    "wav_match_flag",
    "shared_request_flag",
    "shared_match_flag"
]


# ------------------------------------------------------------
# 3. Severity classification
# ------------------------------------------------------------

def classify_severity(affected_percentage):

    # These thresholds are operational prioritisation rules.
    # They do not represent statistical confidence or proof
    # that a record is incorrect.

    if affected_percentage >= 5:
        return "high"

    elif affected_percentage >= 1:
        return "medium"

    else:
        return "low"


# ------------------------------------------------------------
# 4. Save JSON report safely
# ------------------------------------------------------------

def save_json_report(report, file_path):

    # Create the report directory when necessary.
    file_path.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    # Write to a temporary file first.
    temp_path = file_path.with_suffix(".tmp")

    with open(
        temp_path,
        "w",
        encoding="utf-8"
    ) as file:

        json.dump(
            report,
            file,
            indent=4,
            default=str
        )

    # Replace the final report after successful writing.
    temp_path.replace(file_path)


# ------------------------------------------------------------
# 5. Validate dataset schema
# ------------------------------------------------------------

def validate_columns(df):

    # Identify missing columns before running Spark queries.
    missing_columns = [
        column
        for column in REQUIRED_COLUMNS
        if column not in df.columns
    ]

    if missing_columns:

        raise ValueError(
            "Required columns missing from dataset: "
            + ", ".join(missing_columns)
        )


# ------------------------------------------------------------
# 6. Count condition matches
# ------------------------------------------------------------

def count_condition(df, condition):

    # Count records satisfying the supplied condition.
    return df.filter(condition).count()


# ------------------------------------------------------------
# 7. Analyse timestamp relationships
# ------------------------------------------------------------

def analyse_timestamp_consistency(df):

    print("\nChecking timestamp consistency...")

    # Build the timestamp relationships in chronological order.
    timestamp_pairs = [
        (
            "Request before on-scene time",
            "request_datetime",
            "on_scene_datetime"
        ),
        (
            "On-scene time before pickup",
            "on_scene_datetime",
            "pickup_datetime"
        ),
        (
            "Pickup before drop-off",
            "pickup_datetime",
            "dropoff_datetime"
        )
    ]

    results = []

    for check_name, first_column, second_column in timestamp_pairs:

        # Only compare records where both timestamps exist.
        condition = (
            F.col(first_column).isNotNull()
            & F.col(second_column).isNotNull()
            & (
                F.col(first_column)
                > F.col(second_column)
            )
        )

        # Count records where the expected order is violated.
        affected = count_condition(
            df,
            condition
        )

        results.append({

            "check_name": check_name,

            "columns": [
                first_column,
                second_column
            ],

            "affected_records": affected,

            "rule": (
                f"{first_column} should not be later "
                f"than {second_column}."
            ),

            "status": (
                "requires_investigation"
                if affected > 0
                else "no_findings_detected"
            )
        })

    return results


# ------------------------------------------------------------
# 8. Analyse trip duration consistency
# ------------------------------------------------------------

def analyse_duration_consistency(df):

    print("\nChecking trip duration consistency...")

    # Convert timestamp differences into seconds.
    # unix_timestamp is used for compatibility with
    # Spark timestamp types in this project.

    timestamp_duration = (
        F.unix_timestamp("dropoff_datetime")
        - F.unix_timestamp("pickup_datetime")
    )

    # A duration comparison requires both timestamps and
    # a recorded trip_time value.
    comparable_condition = (
        F.col("pickup_datetime").isNotNull()
        & F.col("dropoff_datetime").isNotNull()
        & F.col("trip_time").isNotNull()
    )

    # Calculate the absolute difference in seconds.
    duration_difference = F.abs(
        timestamp_duration - F.col("trip_time")
    )

    # Identify records where the difference exceeds
    # the configured five-minute tolerance.
    mismatch_condition = (
        comparable_condition
        & (
            duration_difference
            > DURATION_TOLERANCE_SECONDS
        )
    )

    affected = count_condition(
        df,
        mismatch_condition
    )

    comparable_records = count_condition(
        df,
        comparable_condition
    )

    return {

        "check_name": "Trip duration versus timestamp duration",

        "columns": [
            "pickup_datetime",
            "dropoff_datetime",
            "trip_time"
        ],

        "comparable_records": comparable_records,

        "affected_records": affected,

        "tolerance_seconds": DURATION_TOLERANCE_SECONDS,

        "rule": (
            "The absolute difference between recorded "
            "trip_time and timestamp-derived duration "
            "should not exceed 300 seconds."
        ),

        "status": (
            "requires_investigation"
            if affected > 0
            else "no_findings_detected"
        )
    }


# ------------------------------------------------------------
# 9. Analyse distance and duration relationship
# ------------------------------------------------------------

def analyse_distance_duration_consistency(df):

    print("\nChecking distance and duration relationships...")

    # Identify trips with positive distance but zero duration.
    # This is a logical inconsistency candidate because
    # positive travel distance normally requires elapsed time.

    positive_distance_zero_duration = (
        F.col("trip_miles").isNotNull()
        & F.col("trip_time").isNotNull()
        & (F.col("trip_miles") > 0)
        & (F.col("trip_time") == 0)
    )

    # Count affected records.
    affected = count_condition(
        df,
        positive_distance_zero_duration
    )

    return {

        "check_name": "Positive distance with zero duration",

        "columns": [
            "trip_miles",
            "trip_time"
        ],

        "affected_records": affected,

        "rule": (
            "A trip with positive recorded distance "
            "should not have zero recorded duration."
        ),

        "status": (
            "requires_investigation"
            if affected > 0
            else "no_findings_detected"
        )
    }


# ------------------------------------------------------------
# 10. Analyse WAV request and match consistency
# ------------------------------------------------------------

def analyse_wav_consistency(df):

    print("\nChecking WAV request and match consistency...")

    # A WAV match without a corresponding WAV request
    # is an investigation candidate.
    condition = (
        F.upper(F.trim(F.col("wav_match_flag"))) == "Y"
    ) & (
        F.upper(F.trim(F.col("wav_request_flag"))) != "Y"
    ) & (
        F.col("wav_match_flag").isNotNull()
        & F.col("wav_request_flag").isNotNull()
    )

    affected = count_condition(
        df,
        condition
    )

    return {

        "check_name": "WAV match without WAV request",

        "columns": [
            "wav_request_flag",
            "wav_match_flag"
        ],

        "affected_records": affected,

        "rule": (
            "A WAV match should have a corresponding "
            "WAV request."
        ),

        "status": (
            "requires_investigation"
            if affected > 0
            else "no_findings_detected"
        )
    }


# ------------------------------------------------------------
# 11. Analyse shared request and match consistency
# ------------------------------------------------------------

def analyse_shared_consistency(df):

    print("\nChecking shared request and match consistency...")

    # A shared match without a corresponding shared request
    # is an investigation candidate.
    condition = (
        F.upper(F.trim(F.col("shared_match_flag"))) == "Y"
    ) & (
        F.upper(F.trim(F.col("shared_request_flag"))) != "Y"
    ) & (
        F.col("shared_match_flag").isNotNull()
        & F.col("shared_request_flag").isNotNull()
    )

    affected = count_condition(
        df,
        condition
    )

    return {

        "check_name": "Shared match without shared request",

        "columns": [
            "shared_request_flag",
            "shared_match_flag"
        ],

        "affected_records": affected,

        "rule": (
            "A shared match should have a corresponding "
            "shared request."
        ),

        "status": (
            "requires_investigation"
            if affected > 0
            else "no_findings_detected"
        )
    }


# ------------------------------------------------------------
# 12. Create severity-classified findings
# ------------------------------------------------------------

def create_findings(check_results, total_records):

    findings = []

    # Process each check result individually.
    for result in check_results:

        affected = result["affected_records"]

        # Calculate the percentage of affected records.
        percentage = (
            affected / total_records * 100
            if total_records > 0 else 0
        )

        # Only create findings when affected records exist.
        if affected > 0:

            severity = classify_severity(
                percentage
            )

            findings.append({

                "category": "consistency",

                "issue": result["check_name"],

                "columns": result["columns"],

                "affected_records": affected,

                "affected_percentage": round(
                    percentage,
                    4
                ),

                "severity": severity,

                "status": "requires_investigation",

                "rule": result["rule"]
            })

    return findings


# ------------------------------------------------------------
# 13. Generate the advanced consistency report
# ------------------------------------------------------------

def generate_consistency_report():

    print("\n==============================================")
    print(" DATAPULSE - ADVANCED CONSISTENCY ANALYSIS")
    print("==============================================")

    # Verify the original dataset exists.
    if not DATA_PATH.exists():

        raise FileNotFoundError(
            f"Dataset not found: {DATA_PATH}"
        )

    # Start Spark.
    spark = get_spark_session()

    try:

        # Load the original Parquet dataset.
        df = spark.read.parquet(
            str(DATA_PATH)
        )

        print("\nDataset loaded successfully.")

        # Validate all required columns.
        validate_columns(df)

        print("Required columns validated.")

        # Count dataset records.
        total_records = df.count()

        print(
            f"Total records: {total_records:,}"
        )

        # ----------------------------------------------------
        # Run all consistency checks.
        # ----------------------------------------------------

        timestamp_results = analyse_timestamp_consistency(
            df
        )

        duration_result = analyse_duration_consistency(
            df
        )

        distance_result = analyse_distance_duration_consistency(
            df
        )

        wav_result = analyse_wav_consistency(
            df
        )

        shared_result = analyse_shared_consistency(
            df
        )

        # Combine all check results.
        all_checks = (
            timestamp_results
            + [
                duration_result,
                distance_result,
                wav_result,
                shared_result
            ]
        )

        # Generate severity-classified findings.
        findings = create_findings(
            all_checks,
            total_records
        )

        # Count checks that produced findings.
        checks_with_findings = sum(
            1
            for result in all_checks
            if result["affected_records"] > 0
        )

        # Count findings by severity.
        severity_summary = {

            "high": sum(
                1 for item in findings
                if item["severity"] == "high"
            ),

            "medium": sum(
                1 for item in findings
                if item["severity"] == "medium"
            ),

            "low": sum(
                1 for item in findings
                if item["severity"] == "low"
            )
        }

        # ----------------------------------------------------
        # Build the final report.
        # ----------------------------------------------------

        report = {

            "report_name": (
                "DataPulse Advanced Consistency Report"
            ),

            "phase": "Phase 2 - Milestone 3",

            "generated_at_utc": (
                datetime.now(timezone.utc).isoformat()
            ),

            "dataset": {

                "name": DATA_PATH.name,

                "total_records": total_records,

                "total_columns": len(df.columns)
            },

            "analysis_configuration": {

                "duration_tolerance_seconds": (
                    DURATION_TOLERANCE_SECONDS
                ),

                "severity_thresholds": {

                    "high": "Affected percentage >= 5%",

                    "medium": "Affected percentage >= 1% and < 5%",

                    "low": "Affected percentage < 1%"
                }
            },

            "consistency_summary": {

                "checks_performed": len(all_checks),

                "checks_with_findings": checks_with_findings,

                "total_findings": len(findings),

                "severity_summary": severity_summary
            },

            "check_results": all_checks,

            "findings": findings,

            "interpretation_note": (
                "Consistency findings are investigation candidates. "
                "Severity represents investigation priority and "
                "does not confirm that a record is defective. "
                "Business assumptions should be verified before "
                "treating any finding as a confirmed data issue."
            ),

            "analysis_status": "completed"
        }

        # Save the report.
        save_json_report(
            report,
            REPORT_PATH
        )

        # ----------------------------------------------------
        # Display summary.
        # ----------------------------------------------------

        print("\n==============================================")
        print(" ADVANCED CONSISTENCY ANALYSIS COMPLETED")
        print("==============================================")

        print(
            f"Checks performed: {len(all_checks)}"
        )

        print(
            f"Checks with findings: {checks_with_findings}"
        )

        print(
            f"Total findings: {len(findings)}"
        )

        print("\nSeverity summary:")

        for severity, count in severity_summary.items():

            print(
                f"{severity.capitalize()}: {count}"
            )

        print(
            f"\nReport saved: {REPORT_PATH}"
        )

    finally:

        # Always stop Spark and release resources.
        spark.stop()


# ------------------------------------------------------------
# 14. Main execution
# ------------------------------------------------------------

if __name__ == "__main__":

    generate_consistency_report()
