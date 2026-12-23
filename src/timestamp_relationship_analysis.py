
from pathlib import Path

from pyspark.sql import functions as F

from spark_session import get_spark_session


# Locate the original dataset.
PROJECT_ROOT = Path(__file__).resolve().parent.parent

DATA_PATH = (
    PROJECT_ROOT
    / "data"
    / "raw"
    / "fhvhv_tripdata_2026-10.parquet"
)


def analyse_timestamp_relationships():

    spark = get_spark_session()

    try:

        # Read the original Parquet dataset.
        df = spark.read.parquet(str(DATA_PATH))

        # Define timestamp-ordering conditions.
        request_after_on_scene = (
            F.col("request_datetime")
            > F.col("on_scene_datetime")
        )

        request_after_pickup = (
            F.col("request_datetime")
            > F.col("pickup_datetime")
        )

        on_scene_after_pickup = (
            F.col("on_scene_datetime")
            > F.col("pickup_datetime")
        )

        # Count all three conditions together.
        results = df.agg(
            F.count("*").alias("total_records"),

            F.sum(
                F.when(request_after_on_scene, 1).otherwise(0)
            ).alias("request_after_on_scene"),

            F.sum(
                F.when(request_after_pickup, 1).otherwise(0)
            ).alias("request_after_pickup"),

            F.sum(
                F.when(on_scene_after_pickup, 1).otherwise(0)
            ).alias("on_scene_after_pickup"),

            F.sum(
                F.when(
                    request_after_on_scene & request_after_pickup,
                    1
                ).otherwise(0)
            ).alias("both_request_conditions"),

        ).first()

        print("\n========== TIMESTAMP RELATIONSHIP ANALYSIS ==========")

        # Display the condition counts.
        for name in results.asDict():

            print(f"{name}: {results[name]:,}")

        # Display records with the largest request/pickup reversal.
        print("\n========== LARGEST REQUEST/PICKUP DIFFERENCES ==========")

        df.filter(request_after_pickup).withColumn(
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
            "difference_minutes"
        ).show(10, truncate=False)

        print("\n========== ANALYSIS COMPLETED ==========")

    finally:
        spark.stop()


if __name__ == "__main__":
    analyse_timestamp_relationships()
