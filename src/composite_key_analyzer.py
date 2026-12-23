
# ============================================================
# DataPulse - Composite-Key Uniqueness Analyzer
# Phase 2 - Milestone 2
#
# Purpose:
# Identify potential duplicate trip records using a
# combination of meaningful trip-identification columns.
#
# Important:
# Matching composite keys are investigation candidates.
# They are not automatically confirmed duplicate records.
# ============================================================

import json
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import functions as F

from spark_session import get_spark_session


# ------------------------------------------------------------
# 1. Define project paths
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
    / "composite_key_analysis_report.json"
)


# ------------------------------------------------------------
# 2. Define the composite key
# ------------------------------------------------------------

# These columns jointly describe a trip's provider,
# dispatching base, pickup/drop-off timestamps and locations.
#
# This is an analytical candidate key, not an official
# guarantee of unique trip identity.

COMPOSITE_KEY_COLUMNS = [
    "hvfhs_license_num",
    "dispatching_base_num",
    "pickup_datetime",
    "dropoff_datetime",
    "PULocationID",
    "DOLocationID"
]


# ------------------------------------------------------------
# 3. Save JSON report safely
# ------------------------------------------------------------

def save_json_report(report, file_path):

    # Create the reports directory if it does not exist.
    file_path.parent.mkdir(parents=True, exist_ok=True)

    # Write to a temporary file first.
    temp_path = file_path.with_suffix(".tmp")

    with open(temp_path, "w", encoding="utf-8") as file:
        json.dump(report, file, indent=4, default=str)

    # Replace the final report only after writing succeeds.
    temp_path.replace(file_path)


# ------------------------------------------------------------
# 4. Validate the required dataset columns
# ------------------------------------------------------------

def validate_columns(df):

    # Get all available dataset column names.
    available_columns = set(df.columns)

    # Identify required columns that are missing.
    missing_columns = [
        column
        for column in COMPOSITE_KEY_COLUMNS
        if column not in available_columns
    ]

    # Stop execution if the dataset schema is unexpected.
    if missing_columns:
        raise ValueError(
            "Required composite-key columns are missing: "
            + ", ".join(missing_columns)
        )


# ------------------------------------------------------------
# 5. Analyse composite-key uniqueness
# ------------------------------------------------------------

def analyse_composite_key(df):

    print("\nRunning composite-key uniqueness analysis...")

    # Count all records in the dataset.
    total_records = df.count()

    # --------------------------------------------------------
    # Identify records with missing key components.
    # --------------------------------------------------------

    # A record with any missing key component cannot be
    # reliably compared using the complete composite key.
    missing_key_condition = None

    for column in COMPOSITE_KEY_COLUMNS:

        condition = F.col(column).isNull()

        if missing_key_condition is None:
            missing_key_condition = condition
        else:
            missing_key_condition = (
                missing_key_condition | condition
            )

    # Count records that have at least one missing key value.
    missing_key_records = (
        df.filter(missing_key_condition).count()
    )

    # Only records with complete key values are analysed.
    complete_key_df = df.filter(
        ~missing_key_condition
    ).select(*COMPOSITE_KEY_COLUMNS)

    # --------------------------------------------------------
    # Group records by the composite key.
    # --------------------------------------------------------

    grouped_keys = (
        complete_key_df
        .groupBy(*COMPOSITE_KEY_COLUMNS)
        .agg(
            F.count("*").alias("record_count")
        )
    )

    # Keep only keys appearing more than once.
    duplicate_key_groups = grouped_keys.filter(
        F.col("record_count") > 1
    )

    # --------------------------------------------------------
    # Calculate duplicate-key metrics.
    # --------------------------------------------------------

    # Calculate all important metrics in one aggregation.
    duplicate_metrics = duplicate_key_groups.agg(

        F.count("*").alias("duplicate_groups"),

        F.sum("record_count").alias(
            "records_in_duplicate_groups"
        ),

        F.sum(
            F.col("record_count") - 1
        ).alias("duplicate_excess_records"),

        F.max("record_count").alias(
            "largest_group_size"
        )
    ).first()

    # Convert missing aggregate values to zero.
    duplicate_groups = (
        duplicate_metrics["duplicate_groups"] or 0
    )

    records_in_duplicate_groups = (
        duplicate_metrics["records_in_duplicate_groups"] or 0
    )

    duplicate_excess_records = (
        duplicate_metrics["duplicate_excess_records"] or 0
    )

    largest_group_size = (
        duplicate_metrics["largest_group_size"] or 0
    )

    # Count records that have complete key components.
    complete_key_records = (
        total_records - missing_key_records
    )

    # Calculate the percentage of records involved in
    # duplicate-key groups.
    affected_percentage = (
        records_in_duplicate_groups
        / complete_key_records * 100
        if complete_key_records > 0 else 0
    )

    # Calculate the percentage of excess duplicate records.
    excess_duplicate_percentage = (
        duplicate_excess_records
        / complete_key_records * 100
        if complete_key_records > 0 else 0
    )

    # --------------------------------------------------------
    # Prepare the result.
    # --------------------------------------------------------

    if duplicate_groups > 0:
        status = "potential_duplicate_keys_detected"
    else:
        status = "no_duplicate_keys_detected"

    result = {

        "key_definition": {
            "description": (
                "Provider, dispatching base, pickup and "
                "drop-off timestamps, pickup location "
                "and drop-off location."
            ),

            "columns": COMPOSITE_KEY_COLUMNS
        },

        "records_analysed": complete_key_records,

        "records_excluded_due_to_missing_key_values": (
            missing_key_records
        ),

        "duplicate_key_groups": duplicate_groups,

        "records_in_duplicate_key_groups": (
            records_in_duplicate_groups
        ),

        "duplicate_excess_records": (
            duplicate_excess_records
        ),

        "largest_duplicate_group_size": largest_group_size,

        "affected_records_percentage": round(
            affected_percentage, 4
        ),

        "duplicate_excess_percentage": round(
            excess_duplicate_percentage, 4
        ),

        "status": status
    }

    return result, total_records


# ------------------------------------------------------------
# 6. Generate the composite-key report
# ------------------------------------------------------------

def generate_composite_key_report():

    print("\n==============================================")
    print(" DATAPULSE - COMPOSITE KEY ANALYSIS")
    print("==============================================")

    # Confirm that the original dataset is available.
    if not DATA_PATH.exists():
        raise FileNotFoundError(
            f"Dataset not found: {DATA_PATH}"
        )

    # Start the Spark session.
    spark = get_spark_session()

    try:

        # Read the original Parquet dataset.
        df = spark.read.parquet(str(DATA_PATH))

        print("\nDataset loaded successfully.")

        # Validate the required composite-key columns.
        validate_columns(df)

        print("Composite-key columns validated.")

        # Perform composite-key uniqueness analysis.
        result, total_records = analyse_composite_key(df)

        # ----------------------------------------------------
        # Build the final JSON report.
        # ----------------------------------------------------

        report = {

            "report_name": (
                "DataPulse Composite-Key Uniqueness Report"
            ),

            "phase": "Phase 2 - Milestone 2",

            "generated_at_utc": (
                datetime.now(timezone.utc).isoformat()
            ),

            "dataset": {
                "name": DATA_PATH.name,
                "total_records": total_records,
                "total_columns": len(df.columns)
            },

            "analysis_method": (
                "Group records using the defined composite key "
                "and identify keys appearing more than once."
            ),

            "interpretation_note": (
                "Repeated composite keys are potential duplicate "
                "trip candidates. They are not automatically "
                "confirmed duplicate records. Further inspection "
                "of the original records is required."
            ),

            "composite_key_analysis": result,

            "analysis_status": "completed"
        }

        # Save the generated report.
        save_json_report(report, REPORT_PATH)

        # ----------------------------------------------------
        # Display the summary.
        # ----------------------------------------------------

        print("\n==============================================")
        print(" COMPOSITE KEY ANALYSIS COMPLETED")
        print("==============================================")

        print(f"Total records: {total_records:,}")

        print(
            "Records analysed: "
            f"{result['records_analysed']:,}"
        )

        print(
            "Records excluded due to missing key values: "
            f"{result['records_excluded_due_to_missing_key_values']:,}"
        )

        print(
            "Duplicate key groups: "
            f"{result['duplicate_key_groups']:,}"
        )

        print(
            "Records in duplicate-key groups: "
            f"{result['records_in_duplicate_key_groups']:,}"
        )

        print(
            "Duplicate excess records: "
            f"{result['duplicate_excess_records']:,}"
        )

        print(f"\nReport saved: {REPORT_PATH}")

    finally:

        # Release Spark resources even if analysis fails.
        spark.stop()


# ------------------------------------------------------------
# 7. Main execution
# ------------------------------------------------------------

if __name__ == "__main__":

    generate_composite_key_report()
