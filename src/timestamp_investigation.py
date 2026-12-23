
# ==============================================
# DataPulse - Timestamp Investigation
# Investigate potential timestamp inconsistencies
# ==============================================

from pathlib import Path

from pyspark.sql import functions as F

from spark_session import get_spark_session


# Define the original dataset location.
PROJECT_ROOT = Path(__file__).resolve().parent.parent

DATA_PATH = (
    PROJECT_ROOT
    / "data"
    / "raw"
    / "fhvhv_tripdata_2026-10.parquet"
)


def investigate_timestamps():

    # Start Spark.
    spark = get_spark_session()

    try:

        # Read the original dataset.
        df = spark.read.parquet(str(DATA_PATH))

        # Calculate time differences in minutes.
        df = (
            df
            .withColumn(
                "request_to_pickup_minutes",
                (
                    F.unix_timestamp("pickup_datetime")
                    - F.unix_timestamp("request_datetime")
                ) / 60
            )
            .withColumn(
                "on_scene_to_pickup_minutes",
                (
                    F.unix_timestamp("pickup_datetime")
                    - F.unix_timestamp("on_scene_datetime")
                ) / 60
            )
        )

        print("\n========== TIMESTAMP INVESTIGATION ==========")

        # Investigate pickup occurring before request.
        print("\n1. PICKUP BEFORE REQUEST")

        df.filter(
            F.col("request_to_pickup_minutes") < 0
        ).select(
            "request_datetime",
            "on_scene_datetime",
            "pickup_datetime",
            "request_to_pickup_minutes"
        ).describe().show()

        # Show representative records.
        df.filter(
            F.col("request_to_pickup_minutes") < 0
        ).select(
            "request_datetime",
            "on_scene_datetime",
            "pickup_datetime",
            "request_to_pickup_minutes"
        ).show(10, truncate=False)

        # Investigate pickup occurring before on-scene time.
        print("\n2. PICKUP BEFORE ON-SCENE")

        df.filter(
            F.col("on_scene_to_pickup_minutes") < 0
        ).select(
            "on_scene_datetime",
            "pickup_datetime",
            "on_scene_to_pickup_minutes"
        ).show(20, truncate=False)

        # Summarise negative fare records.
        print("\n3. NEGATIVE PASSENGER FARES")

        df.filter(
            F.col("base_passenger_fare") < 0
        ).select(
            "base_passenger_fare",
            "driver_pay",
            "trip_miles",
            "trip_time"
        ).describe().show()

        print("\n========== INVESTIGATION COMPLETED ==========")

    finally:
        # Stop Spark after investigation.
        spark.stop()


if __name__ == "__main__":
    investigate_timestamps()
