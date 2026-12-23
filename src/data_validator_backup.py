
# ==============================================
# DataPulse - Data Validation Module
# Phase 2: Investigating Potential Data Issues
# ==============================================

from pathlib import Path

from pyspark.sql import functions as F

from spark_session import get_spark_session


# Define project paths.
PROJECT_ROOT = Path(__file__).resolve().parent.parent

DATA_PATH = (
    PROJECT_ROOT
    / "data"
    / "raw"
    / "fhvhv_tripdata_2026-10.parquet"
)


def validate_dataframe(df, total_rows=None, show_samples=False):
    """
    Validate an already-loaded Spark DataFrame.

    This function does not create or stop a Spark session.
    It can therefore be reused by other DataPulse modules.
    """

    # Count records only when the caller has not supplied the count.
    if total_rows is None:
        total_rows = df.count()

    print("\n========== DATAPULSE DATA VALIDATION ==========")
    print("Total records:", f"{total_rows:,}")

    # ------------------------------------------------
    # 1. Define potential validation conditions
    # ------------------------------------------------

    checks = {
        "Negative trip distance":
            F.col("trip_miles") < 0,

        "Zero trip distance":
            F.col("trip_miles") == 0,

        "Negative trip duration":
            F.col("trip_time") < 0,

        "Zero trip duration":
            F.col("trip_time") == 0,

        "Negative passenger fare":
            F.col("base_passenger_fare") < 0,

        "Negative driver payment":
            F.col("driver_pay") < 0,

        "Drop-off before pickup":
            F.col("dropoff_datetime") < F.col("pickup_datetime"),

        "Pickup before request":
            F.col("pickup_datetime") < F.col("request_datetime"),

        "Pickup before on-scene time":
            F.col("pickup_datetime") < F.col("on_scene_datetime"),

        "Drop-off before on-scene time":
            F.col("dropoff_datetime") < F.col("on_scene_datetime")
    }

    # ------------------------------------------------
    # 2. Count records matching each condition
    # ------------------------------------------------

    print("\n========== VALIDATION RESULTS ==========")

    count_expressions = [
        F.sum(
            F.when(condition, 1).otherwise(0)
        ).alias(name)
        for name, condition in checks.items()
    ]

    results = df.agg(*count_expressions).first().asDict()

    validation_results = {}

    for name, count in results.items():

        count = int(count or 0)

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
    # 3. Display sample suspicious records if requested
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

    print("\nValidation checks performed:", len(checks))

    return validation_results


def validate_dataset():
    """
    Standalone execution of the DataPulse validator.
    """

    # Start the Spark session.
    spark = get_spark_session()

    try:

        # Read the original dataset without modifying it.
        df = spark.read.parquet(str(DATA_PATH))

        # Run the reusable validation function.
        validation_results = validate_dataframe(
            df,
            show_samples=True
        )

        print("\nOriginal dataset remains unchanged.")

        return validation_results

    finally:

        # Stop Spark when standalone execution finishes.
        spark.stop()


if __name__ == "__main__":
    validate_dataset()
