
# ==============================================
# DataPulse - Data Quality Profiler
# Phase 1: Dataset Structure and Completeness
# Processing Engine: Apache Spark
# ==============================================

import json
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, FloatType

from spark_session import get_spark_session


# ------------------------------------------------
# 1. Define project paths
# ------------------------------------------------

# Find the main DataPulse project directory.
PROJECT_ROOT = Path(__file__).resolve().parent.parent

# Original dataset path. This file will only be read.
DATA_PATH = (
    PROJECT_ROOT
    / "data"
    / "raw"
    / "fhvhv_tripdata_2026-10.parquet"
)

# Folder where profiling reports will be saved.
REPORT_DIR = PROJECT_ROOT / "reports"

# JSON report output path.
REPORT_PATH = REPORT_DIR / "data_profile.json"


# ------------------------------------------------
# 2. Production missing-value detection function
# ------------------------------------------------

def build_missing_condition(field):
    """
    Build a Spark condition for detecting missing values.

    Missing-value rules:
    1. SQL NULL values.
    2. NaN values in FloatType and DoubleType columns.
    3. Empty strings.
    4. Whitespace-only strings.

    Numeric zero is considered a valid value.
    """

    # Get the Spark column from the schema field.
    column = F.col(field.name)

    # SQL NULL applies to every supported column type.
    missing_condition = column.isNull()

    # Check NaN only for floating-point columns.
    if isinstance(field.dataType, (DoubleType, FloatType)):
        missing_condition = (
            missing_condition | F.isnan(column)
        )

    # Check empty and whitespace-only strings.
    if field.dataType.typeName() == "string":
        missing_condition = (
            missing_condition
            | (F.trim(column) == "")
        )

    # Return the reusable production condition.
    return missing_condition


# ------------------------------------------------
# 3. Profile the dataset
# ------------------------------------------------

def profile_dataset():

    # Check whether the original dataset exists.
    if not DATA_PATH.exists():
        raise FileNotFoundError(
            f"Dataset not found: {DATA_PATH}"
        )

    # Create the reports folder if it does not exist.
    REPORT_DIR.mkdir(parents=True, exist_ok=True)

    # Reuse the central DataPulse Spark session.
    spark = get_spark_session()

    try:

        print("\n========== DATAPULSE DATA PROFILER ==========")

        # Read the original Parquet dataset.
        df = spark.read.parquet(str(DATA_PATH))

        # ------------------------------------------------
        # 4. Dataset metadata
        # ------------------------------------------------

        print("\n========== DATASET METADATA ==========")

        total_rows = df.count()
        total_columns = len(df.columns)

        print("Total Rows:", f"{total_rows:,}")
        print("Total Columns:", total_columns)

        # ------------------------------------------------
        # 5. Column names and data types
        # ------------------------------------------------

        print("\n========== COLUMN INFORMATION ==========")

        column_types = {
            field.name: field.dataType.simpleString()
            for field in df.schema.fields
        }

        for column, data_type in column_types.items():
            print(f"{column}: {data_type}")

        # ------------------------------------------------
        # 6. Missing value analysis
        # ------------------------------------------------

        print("\n========== MISSING VALUE ANALYSIS ==========")

        missing_expressions = []

        for field in df.schema.fields:

            # Use the production missing-value detection function.
            missing_condition = build_missing_condition(field)

            # Count missing values for the current column.
            missing_expressions.append(
                F.sum(
                    F.when(
                        missing_condition, 1
                    ).otherwise(0)
                ).alias(field.name)
            )

        # Calculate all missing counts in one Spark aggregation.
        missing_result = (
            df.agg(*missing_expressions)
            .first()
            .asDict()
        )

        # Convert missing counts into integers.
        missing_values = {
            column: int(count or 0)
            for column, count in missing_result.items()
        }

        # ------------------------------------------------
        # 7. Detailed completeness statistics
        # ------------------------------------------------

        missing_value_summary = {}

        total_missing_values = sum(missing_values.values())
        total_cells = total_rows * total_columns

        for column, missing_count in missing_values.items():

            # Calculate non-missing records.
            non_missing_count = total_rows - missing_count

            # Calculate column-level missing percentage.
            missing_percentage = (
                missing_count / total_rows * 100
                if total_rows > 0 else 0
            )

            # Calculate column-level completeness percentage.
            completeness_percentage = (
                non_missing_count / total_rows * 100
                if total_rows > 0 else 0
            )

            # Store detailed statistics for this column.
            missing_value_summary[column] = {
                "total_records": total_rows,
                "missing_count": missing_count,
                "non_missing_count": non_missing_count,
                "missing_percentage": round(
                    missing_percentage, 4
                ),
                "completeness_percentage": round(
                    completeness_percentage, 4
                )
            }

            print(
                f"{column}: "
                f"{missing_count:,} missing "
                f"({missing_percentage:.4f}%), "
                f"completeness: "
                f"{completeness_percentage:.4f}%"
            )

        # Calculate overall dataset completeness.
        overall_missing_percentage = (
            total_missing_values / total_cells * 100
            if total_cells > 0 else 0
        )

        overall_completeness_percentage = (
            100 - overall_missing_percentage
        )

        # Count columns containing at least one missing value.
        columns_with_missing_values = sum(
            1
            for count in missing_values.values()
            if count > 0
        )

        # Display completeness summary.
        print("\n========== COMPLETENESS SUMMARY ==========")

        print("Total dataset cells:", f"{total_cells:,}")
        print(
            "Total missing values:",
            f"{total_missing_values:,}"
        )
        print(
            "Columns with missing values:",
            columns_with_missing_values
        )
        print(
            "Overall missing percentage:",
            f"{overall_missing_percentage:.4f}%"
        )
        print(
            "Overall completeness:",
            f"{overall_completeness_percentage:.4f}%"
        )

        # ------------------------------------------------
        # 8. Numerical summary
        # ------------------------------------------------

        print("\n========== NUMERICAL SUMMARY ==========")

        numeric_columns = [
            field.name
            for field in df.schema.fields
            if field.dataType.typeName() in (
                "integer",
                "long",
                "double",
                "float",
                "short",
                "decimal"
            )
        ]

        numeric_summary = []

        if numeric_columns:

            # Generate basic numerical statistics.
            summary_df = df.select(
                *numeric_columns
            ).describe()

            summary_df.show(truncate=False)

            # Collect only the small summary result.
            numeric_summary = [
                row.asDict()
                for row in summary_df.collect()
            ]

        # ------------------------------------------------
        # 9. Prepare profiling report
        # ------------------------------------------------

        report = {
            "dataset_name": DATA_PATH.name,

            # Dataset metadata.
            "total_rows": total_rows,
            "total_columns": total_columns,
            "total_cells": total_cells,

            # Original column data types.
            "column_types": column_types,

            # Basic missing-value counts.
            "missing_values": missing_values,

            # Detailed completeness statistics.
            "completeness": {
                "total_missing_values": total_missing_values,
                "columns_with_missing_values": (
                    columns_with_missing_values
                ),
                "overall_missing_percentage": round(
                    overall_missing_percentage, 4
                ),
                "overall_completeness_percentage": round(
                    overall_completeness_percentage, 4
                ),
                "missing_value_summary": missing_value_summary
            },

            # Numeric descriptive statistics.
            "numeric_summary": numeric_summary
        }

        # ------------------------------------------------
        # 10. Save profiling report
        # ------------------------------------------------

        with open(
            REPORT_PATH,
            "w",
            encoding="utf-8"
        ) as report_file:

            json.dump(
                report,
                report_file,
                indent=4
            )

        print("\n========== PROFILING COMPLETED ==========")

        print("Dataset:", DATA_PATH.name)
        print("Rows:", f"{total_rows:,}")
        print("Columns:", total_columns)
        print("Report saved:", REPORT_PATH)

        return report

    finally:

        # Stop Spark after profiling.
        spark.stop()


# ------------------------------------------------
# 11. Main program
# ------------------------------------------------

if __name__ == "__main__":
    profile_dataset()
