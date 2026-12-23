
from pathlib import Path

from pyspark.sql import functions as F

from spark_session import get_spark_session


# Define the original dataset path.
PROJECT_ROOT = Path(__file__).resolve().parent.parent

DATA_PATH = (
    PROJECT_ROOT
    / "data"
    / "raw"
    / "fhvhv_tripdata_2026-10.parquet"
)


def analyse_timestamp_categories():

    # Start the Spark session.
    spark = get_spark_session()

    try:

        # Read the original Parquet dataset.
        df = spark.read.parquet(str(DATA_PATH))

        # Identify records where request time is after pickup.
        unusual_records = df.filter(
            F.col("request_datetime") > F.col("pickup_datetime")
        )

        print("\n========== TIMESTAMP CATEGORY ANALYSIS ==========")

        print(
            "Records with request after pickup:",
            f"{unusual_records.count():,}"
        )

        # Analyse the distribution of important trip flags.
        flag_columns = [
            "access_a_ride_flag",
            "wav_request_flag",
            "wav_match_flag",
            "shared_request_flag",
            "shared_match_flag"
        ]

        for column_name in flag_columns:

            print(f"\n========== {column_name} ==========")

            unusual_records.groupBy(
                column_name
            ).count().orderBy(
                F.desc("count")
            ).show(truncate=False)

        # Compare the unusual records against the full dataset.
        print("\n========== ACCESS-A-RIDE COMPARISON ==========")

        df.groupBy(
            "access_a_ride_flag"
        ).count().orderBy(
            F.desc("count")
        ).show(truncate=False)

        # Inspect records with the largest timestamp reversal.
        print("\n========== EXTREME TIMESTAMP EXAMPLES ==========")

        unusual_records.withColumn(
            "difference_minutes",
            (
                F.unix_timestamp("request_datetime")
                - F.unix_timestamp("pickup_datetime")
            ) / 60
        ).orderBy(
            F.desc("difference_minutes")
        ).select(
            "request_datetime",
            "on_scene_datetime",
            "pickup_datetime",
            "access_a_ride_flag",
            "wav_request_flag",
            "wav_match_flag",
            "difference_minutes"
        ).show(15, truncate=False)

        print("\n========== ANALYSIS COMPLETED ==========")

    finally:
        # Stop Spark.
        spark.stop()


if __name__ == "__main__":
    analyse_timestamp_categories()
