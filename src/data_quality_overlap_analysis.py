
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


def analyse_quality_overlap():

    spark = get_spark_session()

    try:

        # Read original data without modifying it.
        df = spark.read.parquet(str(DATA_PATH))

        # Identify the two conditions.
        reversal = (
            F.col("request_datetime")
            > F.col("pickup_datetime")
        )

        missing_origin = (
            F.col("originating_base_num").isNull()
        )

        # Calculate overlapping conditions for each dispatching base.
        results = df.groupBy(
            "dispatching_base_num"
        ).agg(

            F.count("*").alias("total_records"),

            F.sum(
                F.when(reversal, 1).otherwise(0)
            ).alias("timestamp_reversals"),

            F.sum(
                F.when(missing_origin, 1).otherwise(0)
            ).alias("missing_originating_base"),

            F.sum(
                F.when(
                    reversal & missing_origin, 1
                ).otherwise(0)
            ).alias("both_conditions")

        ).withColumn(

            "reversals_with_missing_origin_pct",
            F.round(
                F.col("both_conditions")
                / F.col("timestamp_reversals") * 100,
                2
            )

        ).orderBy(
            "dispatching_base_num"
        )

        print("\n========== DATA QUALITY OVERLAP ==========")

        results.show(30, truncate=False)

        print("\n========== ANALYSIS COMPLETED ==========")

    finally:

        # Stop Spark.
        spark.stop()


if __name__ == "__main__":
    analyse_quality_overlap()
