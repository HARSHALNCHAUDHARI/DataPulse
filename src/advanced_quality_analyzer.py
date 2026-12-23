
# ============================================================
# DataPulse - Advanced Quality Analyzer
# Phase 2: Milestone 1
# Categorical Integrity + Statistical Anomaly Detection
# ============================================================

import json
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import functions as F

from spark_session import get_spark_session


# ------------------------------------------------------------
# 1. PROJECT CONFIGURATION
# ------------------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parent.parent

DATA_PATH = (
    PROJECT_ROOT
    / "data"
    / "raw"
    / "fhvhv_tripdata_2026-10.parquet"
)

REPORT_DIR = PROJECT_ROOT / "reports"

OUTPUT_PATH = REPORT_DIR / "advanced_quality_report.json"


# ------------------------------------------------------------
# 2. ANALYSIS CONFIGURATION
# ------------------------------------------------------------

# These columns should contain only Y or N.
FLAG_COLUMNS = [
    "shared_request_flag",
    "shared_match_flag",
    "access_a_ride_flag",
    "wav_request_flag",
    "wav_match_flag",
]

ALLOWED_FLAG_VALUES = ["Y", "N"]

# Numeric columns selected for statistical anomaly analysis.
NUMERIC_COLUMNS = [
    "trip_miles",
    "trip_time",
    "base_passenger_fare",
    "driver_pay",
    "tips",
]

# Approximate quantile calculation error.
# A value of 0.01 provides a practical balance for large datasets.
QUANTILE_RELATIVE_ERROR = 0.01


# ------------------------------------------------------------
# 3. HELPER FUNCTIONS
# ------------------------------------------------------------

def safe_percentage(count, total):
    """Calculate percentage safely without division by zero."""

    if total == 0:
        return 0.0

    return round((count / total) * 100, 4)


def save_json_report(report, output_path):
    """Save the report safely as formatted JSON."""

    REPORT_DIR.mkdir(parents=True, exist_ok=True)

    # Write to a temporary file before replacing the final report.
    temporary_path = output_path.with_suffix(".tmp")

    with open(temporary_path, "w", encoding="utf-8") as file:
        json.dump(report, file, indent=4, ensure_ascii=False)

    temporary_path.replace(output_path)


# ------------------------------------------------------------
# 4. CATEGORICAL INTEGRITY ANALYSIS
# ------------------------------------------------------------

def analyse_categorical_integrity(df, total_records):
    """
    Identify unexpected values in Y/N categorical flag columns.

    Null values are excluded because missing-value analysis
    is already handled by the Phase 1 completeness module.
    """

    results = {}

    available_columns = [
        column
        for column in FLAG_COLUMNS
        if column in df.columns
    ]

    for column in available_columns:

        # Trim whitespace and convert values to uppercase
        # before checking the allowed categories.
        cleaned_value = F.upper(
            F.trim(F.col(column).cast("string"))
        )

        # Select non-null values that are not Y or N.
        invalid_condition = (
            F.col(column).isNotNull()
            & (~cleaned_value.isin(ALLOWED_FLAG_VALUES))
        )

        invalid_count = df.filter(invalid_condition).count()

        # Count valid and null records for context.
        null_count = df.filter(
            F.col(column).isNull()
        ).count()

        valid_count = (
            total_records - null_count - invalid_count
        )

        results[column] = {
            "allowed_values": ALLOWED_FLAG_VALUES,
            "valid_records": valid_count,
            "invalid_records": invalid_count,
            "null_records": null_count,
            "invalid_percentage": safe_percentage(
                invalid_count,
                total_records
            ),
            "status": (
                "requires_investigation"
                if invalid_count > 0
                else "no_invalid_values_detected"
            ),
        }

    return results


# ------------------------------------------------------------
# 5. STATISTICAL ANOMALY DETECTION USING IQR
# ------------------------------------------------------------

def analyse_numeric_outliers(df, total_records):
    """
    Detect statistical outlier candidates using IQR.

    IQR = Q3 - Q1
    Lower Fence = Q1 - 1.5 * IQR
    Upper Fence = Q3 + 1.5 * IQR

    Approximate quantiles are used to make the analysis
    practical for a large Spark dataset.
    """

    results = {}

    available_columns = [
        column
        for column in NUMERIC_COLUMNS
        if column in df.columns
    ]

    if not available_columns:
        return results

    # Convert selected columns to double for consistent
    # statistical calculations.
    numeric_df = df.select(
        *[
            F.col(column).cast("double").alias(column)
            for column in available_columns
        ]
    )

    # Calculate Q1 and Q3 using Spark's distributed algorithm.
    quantile_results = numeric_df.approxQuantile(
        available_columns,
        [0.25, 0.75],
        QUANTILE_RELATIVE_ERROR
    )

    for index, column in enumerate(available_columns):

        q1 = quantile_results[index][0]
        q3 = quantile_results[index][1]

        # Skip columns where quantiles cannot be calculated.
        if q1 is None or q3 is None:
            continue

        iqr = q3 - q1

        lower_fence = q1 - (1.5 * iqr)
        upper_fence = q3 + (1.5 * iqr)

        value = F.col(column)

        # Exclude null and NaN values from outlier analysis.
        valid_condition = (
            value.isNotNull()
            & (~F.isnan(value))
        )

        # Count values outside the IQR boundaries.
        counts = numeric_df.agg(
            F.sum(
                F.when(
                    valid_condition & (value < lower_fence),
                    1
                ).otherwise(0)
            ).alias("lower_outliers"),

            F.sum(
                F.when(
                    valid_condition & (value > upper_fence),
                    1
                ).otherwise(0)
            ).alias("upper_outliers"),

            F.sum(
                F.when(valid_condition, 1).otherwise(0)
            ).alias("valid_records")
        ).first()

        lower_count = int(counts["lower_outliers"] or 0)
        upper_count = int(counts["upper_outliers"] or 0)
        valid_count = int(counts["valid_records"] or 0)

        total_outliers = lower_count + upper_count

        results[column] = {
            "method": "Interquartile Range (IQR)",
            "quantile_relative_error": QUANTILE_RELATIVE_ERROR,
            "q1": round(float(q1), 4),
            "q3": round(float(q3), 4),
            "iqr": round(float(iqr), 4),
            "lower_fence": round(float(lower_fence), 4),
            "upper_fence": round(float(upper_fence), 4),
            "valid_records": valid_count,
            "lower_outliers": lower_count,
            "upper_outliers": upper_count,
            "total_outlier_candidates": total_outliers,
            "outlier_percentage": safe_percentage(
                total_outliers,
                valid_count
            ),
            "status": (
                "outlier_candidates_detected"
                if total_outliers > 0
                else "no_outlier_candidates_detected"
            ),
        }

    return results


# ------------------------------------------------------------
# 6. GENERATE ADVANCED QUALITY REPORT
# ------------------------------------------------------------

def generate_advanced_quality_report():

    print("\n==============================================")
    print(" DATAPULSE - ADVANCED QUALITY ANALYSIS")
    print("==============================================")

    # Verify that the source dataset exists.
    if not DATA_PATH.exists():
        raise FileNotFoundError(
            f"Dataset not found: {DATA_PATH}"
        )

    spark = get_spark_session()

    try:

        # Load the original Parquet dataset.
        df = spark.read.parquet(str(DATA_PATH))

        print("\nDataset loaded successfully.")

        # Count records for percentage calculations.
        total_records = df.count()

        print(f"Total records: {total_records:,}")

        # Run categorical integrity analysis.
        print("\nRunning categorical integrity analysis...")

        categorical_results = analyse_categorical_integrity(
            df,
            total_records
        )

        # Run statistical anomaly detection.
        print("\nRunning IQR-based anomaly detection...")

        numeric_results = analyse_numeric_outliers(
            df,
            total_records
        )

        # Count columns with categorical findings.
        categorical_findings = sum(
            1
            for result in categorical_results.values()
            if result["invalid_records"] > 0
        )

        # Count numeric columns with outlier candidates.
        numeric_findings = sum(
            1
            for result in numeric_results.values()
            if result["total_outlier_candidates"] > 0
        )

        # Prepare the final structured report.
        report = {
            "report_name": "DataPulse Advanced Quality Report",
            "phase": "Phase 2 - Milestone 1",
            "generated_at_utc": datetime.now(
                timezone.utc
            ).isoformat(),

            "dataset": {
                "name": DATA_PATH.name,
                "total_records": total_records,
                "total_columns": len(df.columns),
            },

            "analysis_configuration": {
                "categorical_allowed_values": ALLOWED_FLAG_VALUES,
                "numeric_columns": NUMERIC_COLUMNS,
                "outlier_method": "IQR",
                "iqr_multiplier": 1.5,
                "quantile_relative_error": (
                    QUANTILE_RELATIVE_ERROR
                ),
            },

            "categorical_integrity": {
                "columns_analysed": len(categorical_results),
                "columns_with_findings": categorical_findings,
                "results": categorical_results,
            },

            "statistical_anomalies": {
                "columns_analysed": len(numeric_results),
                "columns_with_outlier_candidates": numeric_findings,
                "results": numeric_results,
            },

            "interpretation_note": (
                "Statistical outliers and unexpected categorical "
                "values are investigation candidates. They are "
                "not automatically confirmed data defects."
            ),
        }

        # Save the report to the reports directory.
        save_json_report(report, OUTPUT_PATH)

        print("\n==============================================")
        print(" ADVANCED ANALYSIS COMPLETED")
        print("==============================================")

        print(
            f"Categorical columns analysed: "
            f"{len(categorical_results)}"
        )

        print(
            f"Categorical columns with findings: "
            f"{categorical_findings}"
        )

        print(
            f"Numeric columns analysed: "
            f"{len(numeric_results)}"
        )

        print(
            f"Numeric columns with outlier candidates: "
            f"{numeric_findings}"
        )

        print(f"\nReport saved: {OUTPUT_PATH}")

    finally:

        # Release Spark resources after analysis.
        spark.stop()


# ------------------------------------------------------------
# 7. MAIN EXECUTION
# ------------------------------------------------------------

if __name__ == "__main__":

    generate_advanced_quality_report()
