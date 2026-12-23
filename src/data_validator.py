
# ==============================================
# DataPulse - Data Validation Module
# Phase 1: Data Validation and Duration Analysis
# ==============================================

from pathlib import Path

from pyspark.sql import functions as F

from spark_session import get_spark_session


# ------------------------------------------------
# 1. Define project paths
# ------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parent.parent

DATA_PATH = (
    PROJECT_ROOT
    / "data"
    / "raw"
    / "fhvhv_tripdata_2026-10.parquet"
)


# ------------------------------------------------
# 2. Reusable DataFrame validation function
# ------------------------------------------------

def validate_dataframe(df, total_rows=None, show_samples=False):
    """
    Validate an already-loaded Spark DataFrame.

    This function does not create or stop a Spark session.
    It can be reused by other DataPulse modules.
    """

    # Count records only when the caller has not supplied the count.
    if total_rows is None:
        total_rows = df.count()

    print("\n========== DATAPULSE DATA VALIDATION ==========")
    print("Total records:", f"{total_rows:,}")

    # ------------------------------------------------
    # 2.1 Calculate actual trip duration
    # ------------------------------------------------

    # Convert timestamps into Unix seconds and calculate actual duration.
    actual_duration_seconds = (
        F.unix_timestamp(F.col("dropoff_datetime"))
        - F.unix_timestamp(F.col("pickup_datetime"))
    )

    # Calculate the absolute difference from recorded trip duration.
    duration_difference = F.abs(
        actual_duration_seconds - F.col("trip_time")
    )

    # Identify records where either timestamp is missing.
    missing_duration_timestamps = (
        F.col("pickup_datetime").isNull()
        | F.col("dropoff_datetime").isNull()
    )

    # ------------------------------------------------
    # 2.2 Define all 13 validation conditions
    # ------------------------------------------------

    checks = {

        # Distance validation.
        "Negative trip distance":
            F.col("trip_miles") < 0,

        "Zero trip distance":
            F.col("trip_miles") == 0,

        # Recorded duration validation.
        "Negative trip duration":
            F.col("trip_time") < 0,

        "Zero trip duration":
            F.col("trip_time") == 0,

        # Financial validation.
        "Negative passenger fare":
            F.col("base_passenger_fare") < 0,

        "Negative driver payment":
            F.col("driver_pay") < 0,

        # Timestamp relationship validation.
        "Drop-off before pickup":
            F.col("dropoff_datetime") < F.col("pickup_datetime"),

        "Pickup before request":
            F.col("pickup_datetime") < F.col("request_datetime"),

        "Pickup before on-scene time":
            F.col("pickup_datetime") < F.col("on_scene_datetime"),

        "Drop-off before on-scene time":
            F.col("dropoff_datetime") < F.col("on_scene_datetime"),

        # Additional duration analysis.
        "Trip duration exceeds 2 hours":
            F.col("trip_time") > 7200,

        "Duration mismatch above 5 minutes": (
            (~missing_duration_timestamps)
            & (duration_difference > 300)
        ),

        "Missing timestamps for duration comparison":
            missing_duration_timestamps
    }

    # ------------------------------------------------
    # 2.3 Execute all validation checks together
    # ------------------------------------------------

    print("\n========== VALIDATION RESULTS ==========")

    # Build one Spark aggregation containing all 13 checks.
    count_expressions = [
        F.sum(
            F.when(condition, 1).otherwise(0)
        ).alias(name)
        for name, condition in checks.items()
    ]

    # Execute the aggregation.
    results = df.agg(*count_expressions).first().asDict()

    validation_results = {}

    # Convert aggregation results into a structured dictionary.
    for name, count in results.items():

        # Convert missing aggregation results to zero.
        count = int(count or 0)

        # Calculate the percentage of affected records.
        percentage = (
            count / total_rows * 100
            if total_rows > 0 else 0
        )

        validation_results[name] = {
            "affected_records": count,
            "affected_percentage": round(percentage, 4)
        }

        print(
            f"{name}: {count:,} records "
            f"({percentage:.4f}%)"
        )

    # ------------------------------------------------
    # 2.4 Display sample suspicious records
    # ------------------------------------------------

    if show_samples:

        print("\n========== SAMPLE NEGATIVE FARE RECORDS ==========")

        df.filter(
            checks["Negative passenger fare"]
        ).select(
            "pickup_datetime",
            "dropoff_datetime",
            "trip_miles",
            "base_passenger_fare",
            "driver_pay"
        ).show(10, truncate=False)

        print("\n========== SAMPLE TIMESTAMP ISSUES ==========")

        timestamp_condition = (
            checks["Drop-off before pickup"]
            | checks["Pickup before request"]
            | checks["Pickup before on-scene time"]
            | checks["Drop-off before on-scene time"]
        )

        df.filter(
            timestamp_condition
        ).select(
            "request_datetime",
            "on_scene_datetime",
            "pickup_datetime",
            "dropoff_datetime"
        ).show(10, truncate=False)

        print("\n========== SAMPLE DURATION MISMATCHES ==========")

        df.filter(
            checks["Duration mismatch above 5 minutes"]
        ).select(
            "pickup_datetime",
            "dropoff_datetime",
            "trip_time"
        ).withColumn(
            "actual_duration_seconds",
            actual_duration_seconds
        ).withColumn(
            "duration_difference_seconds",
            duration_difference
        ).show(10, truncate=False)

    # ------------------------------------------------
    # 2.5 Display validation summary
    # ------------------------------------------------

    print("\nValidation checks performed:", len(validation_results))

    return validation_results


# ------------------------------------------------
# 3. Standalone dataset validation
# ------------------------------------------------

def validate_dataset():
    """
    Standalone execution of the DataPulse validator.
    """

    print("\nStarting standalone dataset validation...")

    # Check whether the original dataset exists.
    if not DATA_PATH.exists():
        raise FileNotFoundError(
            f"Dataset not found: {DATA_PATH}"
        )

    # Start the Spark session.
    spark = get_spark_session()

    try:

        # Read the original dataset without modifying it.
        df = spark.read.parquet(str(DATA_PATH))

        # Count records for validation.
        total_rows = df.count()

        # Run all 13 reusable validation checks.
        validation_results = validate_dataframe(
            df,
            total_rows=total_rows,
            show_samples=True
        )

        # ------------------------------------------------
        # 3.1 Display integration diagnostic
        # ------------------------------------------------

        print("\n========== INTEGRATION DIAGNOSTIC ==========")

        print(
            "Validation result type:",
            type(validation_results)
        )

        print(
            "Validation checks returned:",
            len(validation_results)
        )

        # Display every check returned by the validator.
        for check_name, result in validation_results.items():

            print(
                f"{check_name}: "
                f"{result['affected_records']:,} records"
            )

        # ------------------------------------------------
        # 3.2 Verify expected validation count
        # ------------------------------------------------

        expected_checks = 13
        actual_checks = len(validation_results)

        if actual_checks != expected_checks:
            raise RuntimeError(
                f"Expected {expected_checks} validation checks, "
                f"but received {actual_checks}."
            )

        print("\nValidation verification: PASSED")
        print("All 13 validation checks executed successfully.")

        print("\nOriginal dataset remains unchanged.")

        return validation_results

    finally:

        # Stop Spark when standalone execution finishes.
        spark.stop()


# ------------------------------------------------
# 4. Main execution
# ------------------------------------------------

if __name__ == "__main__":

    validate_dataset()
