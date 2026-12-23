
import os
import sys
import json
from datetime import datetime

from pyspark.sql import functions as F

# Add the project root to Python's import path.
PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, PROJECT_ROOT)

from src.spark_session import get_spark_session


# ---------------------------------------------------------
# 1. Project paths
# ---------------------------------------------------------

DATA_PATH = os.path.join(
    PROJECT_ROOT,
    "data",
    "raw",
    "fhvhv_tripdata_2026-10.parquet"
)

REPORT_PATH = os.path.join(
    PROJECT_ROOT,
    "reports",
    "duplicate_analysis_report.json"
)


def main():

    spark = None

    try:
        # -------------------------------------------------
        # 2. Start Spark and read the original dataset
        # -------------------------------------------------

        spark = get_spark_session()

        print("\nReading original Parquet dataset...")

        df = spark.read.parquet(DATA_PATH)

        columns = df.columns

        total_records = df.count()

        print(f"Total records: {total_records:,}")
        print(f"Total columns: {len(columns)}")

        # -------------------------------------------------
        # 3. Generate SHA-256 fingerprint for each row
        # -------------------------------------------------

        print("\nGenerating row fingerprints...")

        row_json = F.to_json(
            F.struct(*[F.col(c) for c in columns]),
            {"ignoreNullFields": "false"}
        )

        fingerprint_df = df.select(
            F.sha2(row_json, 256).alias("row_hash")
        )

        # -------------------------------------------------
        # 4. Identify repeated fingerprints
        # -------------------------------------------------

        print("Grouping compact fingerprints...")

        hash_counts = (
            fingerprint_df
            .groupBy("row_hash")
            .agg(F.count("*").alias("record_count"))
        )

        # Count distinct fingerprints.
        fingerprint_summary = hash_counts.agg(
            F.count("*").alias("distinct_fingerprints"),
            F.sum("record_count").alias("total_records")
        ).first()

        distinct_fingerprints = int(
            fingerprint_summary["distinct_fingerprints"]
        )

        # -------------------------------------------------
        # 5. Select possible duplicate fingerprints
        # -------------------------------------------------

        candidate_hashes = (
            hash_counts
            .filter(F.col("record_count") > 1)
            .select("row_hash")
        )

        print("Verifying candidate duplicate groups...")

        # Broadcast only the candidate fingerprint list.
        candidate_rows = (
            df
            .withColumn("row_hash", F.sha2(row_json, 256))
            .join(
                F.broadcast(candidate_hashes),
                on="row_hash",
                how="inner"
            )
            .drop("row_hash")
        )

        # -------------------------------------------------
        # 6. Verify duplicates using all original columns
        # -------------------------------------------------

        exact_duplicate_groups = (
            candidate_rows
            .groupBy(*columns)
            .agg(F.count("*").alias("record_count"))
            .filter(F.col("record_count") > 1)
        )

        duplicate_summary = exact_duplicate_groups.agg(
            F.count("*").alias("duplicate_groups"),
            F.sum("record_count").alias(
                "records_in_duplicate_groups"
            ),
            F.sum(F.col("record_count") - 1).alias(
                "duplicate_excess_records"
            )
        ).first()

        duplicate_groups = int(
            duplicate_summary["duplicate_groups"] or 0
        )

        records_in_duplicate_groups = int(
            duplicate_summary["records_in_duplicate_groups"] or 0
        )

        duplicate_excess_records = int(
            duplicate_summary["duplicate_excess_records"] or 0
        )

        # Exact distinct count is total records minus excess copies.
        distinct_records = total_records - duplicate_excess_records

        # -------------------------------------------------
        # 7. Calculate duplicate percentages
        # -------------------------------------------------

        duplicate_percentage = (
            duplicate_excess_records / total_records * 100
            if total_records else 0
        )

        duplicate_group_percentage = (
            duplicate_groups / distinct_records * 100
            if distinct_records else 0
        )

        # -------------------------------------------------
        # 8. Display summary
        # -------------------------------------------------

        print("\n========== DUPLICATE ANALYSIS ==========")

        print(f"Total records: {total_records:,}")
        print(f"Distinct fingerprints: {distinct_fingerprints:,}")
        print(f"Distinct exact records: {distinct_records:,}")
        print(f"Duplicate groups: {duplicate_groups:,}")

        print(
            "Records in duplicate groups: "
            f"{records_in_duplicate_groups:,}"
        )

        print(
            f"Excess duplicate records: {duplicate_excess_records:,}"
        )

        print(
            f"Duplicate percentage: {duplicate_percentage:.4f}%"
        )

        # -------------------------------------------------
        # 9. Get sample duplicate groups
        # -------------------------------------------------

        print("\nSample duplicate groups:")

        sample_rows = (
            exact_duplicate_groups
            .limit(10)
            .collect()
        )

        samples = []

        for row in sample_rows:

            sample = row.asDict(recursive=True)

            samples.append(sample)

            print(sample)

        # -------------------------------------------------
        # 10. Prepare JSON report
        # -------------------------------------------------

        report = {
            "analysis": "Duplicate Record Analysis",
            "dataset": "fhvhv_tripdata_2026-10.parquet",
            "total_records": total_records,
            "total_columns": len(columns),
            "distinct_fingerprints": distinct_fingerprints,
            "distinct_records": distinct_records,
            "duplicate_groups": duplicate_groups,
            "records_in_duplicate_groups": records_in_duplicate_groups,
            "duplicate_excess_records": duplicate_excess_records,
            "duplicate_percentage": round(
                duplicate_percentage, 4
            ),
            "analysis_method": (
                "SHA-256 fingerprinting followed by full-column "
                "verification of candidate groups"
            ),
            "analysis_status": "completed",
            "generated_at": datetime.now().isoformat(),
            "sample_duplicate_groups": samples
        }

        os.makedirs(
            os.path.dirname(REPORT_PATH),
            exist_ok=True
        )

        with open(REPORT_PATH, "w", encoding="utf-8") as file:

            json.dump(
                report,
                file,
                indent=4,
                default=str
            )

        print("\nDuplicate analysis report saved:")
        print(REPORT_PATH)

        print("\nDuplicate analysis completed successfully!")

    except Exception as error:

        print("\nDuplicate analysis failed:")
        print(str(error))

        raise

    finally:

        # Always stop Spark, even if an error occurs.
        if spark is not None:
            spark.stop()


if __name__ == "__main__":
    main()
