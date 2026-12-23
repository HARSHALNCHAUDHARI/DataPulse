
# ==========================================
# DataPulse - Spark Dataset Integration Test
# Purpose: Read and inspect the NYC TLC Parquet dataset
# ==========================================

import os
import sys
from pathlib import Path

# --------------------------------------------------
# 1. Configure Python for Spark workers
# --------------------------------------------------

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

# --------------------------------------------------
# 2. Import PySpark
# --------------------------------------------------

from pyspark.sql import SparkSession

# --------------------------------------------------
# 3. Define project and dataset paths
# --------------------------------------------------

# Get the DataPulse project root directory.
PROJECT_ROOT = Path(__file__).resolve().parent.parent

# Define the raw Parquet dataset location.
DATASET_PATH = (
    PROJECT_ROOT
    / "data"
    / "raw"
    / "fhvhv_tripdata_2026-10.parquet"
)

# Stop if the dataset file does not exist.
if not DATASET_PATH.exists():
    raise FileNotFoundError(
        f"Dataset not found: {DATASET_PATH}"
    )

# --------------------------------------------------
# 4. Create Spark session
# --------------------------------------------------

spark = (
    SparkSession.builder
    .master("local[*]")
    .appName("DataPulse-Dataset-Integration-Test")
    .config("spark.pyspark.python", sys.executable)
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.ui.enabled", "false")
    .getOrCreate()
)

# Reduce unnecessary Spark log messages.
spark.sparkContext.setLogLevel("ERROR")

try:

    # --------------------------------------------------
    # 5. Read the Parquet dataset
    # --------------------------------------------------

    print("\n========== DATAPULSE DATASET TEST ==========")

    print("\nReading Parquet dataset...")

    df = spark.read.parquet(str(DATASET_PATH))

    print("Dataset loaded successfully!")

    # --------------------------------------------------
    # 6. Display dataset schema
    # --------------------------------------------------

    print("\n========== DATASET SCHEMA ==========")

    df.printSchema()

    # --------------------------------------------------
    # 7. Display column information
    # --------------------------------------------------

    print("\n========== COLUMN INFORMATION ==========")

    print("Total columns:", len(df.columns))
    print("Column names:", df.columns)

    # --------------------------------------------------
    # 8. Count dataset records
    # --------------------------------------------------

    print("\n========== RECORD COUNT ==========")

    total_records = df.count()

    print("Total records:", f"{total_records:,}")

    # --------------------------------------------------
    # 9. Display sample records
    # --------------------------------------------------

    print("\n========== SAMPLE RECORDS ==========")

    df.show(5, truncate=False)

    # --------------------------------------------------
    # 10. Display final test status
    # --------------------------------------------------

    print("\n========== TEST SUMMARY ==========")

    print("Dataset path:", DATASET_PATH)
    print("Total records:", f"{total_records:,}")
    print("Total columns:", len(df.columns))
    print("Spark dataset integration test completed!")

finally:

    # Always stop Spark and release resources.
    spark.stop()
