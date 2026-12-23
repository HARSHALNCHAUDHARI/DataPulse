
from pathlib import Path

from pyspark.sql import functions as F

from spark_session import get_spark_session


# Define the dataset path.
PROJECT_ROOT = Path(__file__).resolve().parent.parent

DATA_PATH = (
    PROJECT_ROOT
    / "data"
    / "raw"
    / "fhvhv_tripdata_2026-10.parquet"
)


def compare_dispatching_bases():

    spark = get_spark_session()

    try:

        # Read the original dataset.
        df = spark.read.parquet(str(DATA_PATH))

        # Identify potential timestamp reversals.
        reversal_condition = (
            F.col("request_datetime")
            > F.col("pickup_datetime")
        )

        # Calculate total and reversal records per dispatching base.
        base_summary = df.groupBy(
            "dispatching_base_num"
        ).agg(

            F.count("*").alias("total_trips"),

            F.sum(
                F.when(reversal_condition, 1).otherwise(0)
            ).alias("reversal_records")

        ).withColumn(

            "normal_records",
            F.col("total_trips") - F.col("reversal_records")

        ).withColumn(

            "reversal_percentage",
            F.round(
                F.col("reversal_records")
                / F.col("total_trips") * 100,
                4
            )

        ).orderBy(
            F.desc("reversal_records")
        )

        print("\n========== DISPATCHING BASE COMPARISON ==========")

        base_summary.show(30, truncate=False)

        # Compare the complete dataset against the candidate records.
        print("\n========== OVERALL TIMESTAMP REVERSAL RATE ==========")

        df.agg(
            F.count("*").alias("total_records"),

            F.sum(
                F.when(reversal_condition, 1).otherwise(0)
            ).alias("reversal_records"),

            F.round(
                F.sum(
                    F.when(reversal_condition, 1).otherwise(0)
                ) / F.count("*") * 100,
                4
            ).alias("reversal_percentage")

        ).show(truncate=False)

        # Compare missing originating base values.
        print("\n========== ORIGINATING BASE MISSINGNESS ==========")

        df.groupBy(
            "dispatching_base_num"
        ).agg(

            F.count("*").alias("total_records"),

            F.sum(
                F.when(
                    F.col("originating_base_num").isNull(), 1
                ).otherwise(0)
            ).alias("missing_originating_base")

        ).withColumn(

            "missing_percentage",
            F.round(
                F.col("missing_originating_base")
                / F.col("total_records") * 100,
                4
            )

        ).orderBy(
            F.desc("total_records")
        ).show(30, truncate=False)

        print("\n========== COMPARISON COMPLETED ==========")

    finally:

        # Stop Spark.
        spark.stop()


if __name__ == "__main__":
    compare_dispatching_bases()
