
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


def analyse_timestamp_sources():

    spark = get_spark_session()

    try:

        # Load the original dataset.
        df = spark.read.parquet(str(DATA_PATH))

        # Keep records where request time is after pickup time.
        unusual = (
            df
            .filter(
                F.col("request_datetime")
                > F.col("pickup_datetime")
            )
            .withColumn(
                "difference_minutes",
                (
                    F.unix_timestamp("request_datetime")
                    - F.unix_timestamp("pickup_datetime")
                ) / 60
            )
        )

        print("\n========== TIMESTAMP SOURCE ANALYSIS ==========")

        # Group timestamp differences into ranges.
        print("\n1. TIMESTAMP DIFFERENCE DISTRIBUTION")

        unusual.withColumn(
            "difference_range",
            F.when(
                F.col("difference_minutes") < 5, "Below 5 minutes"
            ).when(
                F.col("difference_minutes") < 15, "5 to 15 minutes"
            ).when(
                F.col("difference_minutes") < 30, "15 to 30 minutes"
            ).when(
                F.col("difference_minutes") < 60, "30 to 60 minutes"
            ).otherwise("Above 60 minutes")
        ).groupBy(
            "difference_range"
        ).count().orderBy(
            "difference_range"
        ).show(truncate=False)

        # Analyse licence categories.
        print("\n2. LICENCE TYPE DISTRIBUTION")

        unusual.groupBy(
            "hvfhs_license_num"
        ).count().orderBy(
            F.desc("count")
        ).show(truncate=False)

        # Analyse dispatching bases.
        print("\n3. TOP 15 DISPATCHING BASES")

        unusual.groupBy(
            "dispatching_base_num"
        ).count().orderBy(
            F.desc("count")
        ).show(15, truncate=False)

        # Analyse originating bases.
        print("\n4. TOP 15 ORIGINATING BASES")

        unusual.groupBy(
            "originating_base_num"
        ).count().orderBy(
            F.desc("count")
        ).show(15, truncate=False)

        print("\n========== ANALYSIS COMPLETED ==========")

    finally:

        # Close the Spark session.
        spark.stop()


if __name__ == "__main__":
    analyse_timestamp_sources()
