
import os
import sys

from pyspark.sql import SparkSession

# Ensure Spark uses the active virtual environment.
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

# Bind Spark communication explicitly to localhost.
spark = (
    SparkSession.builder
    .master("local[1]")
    .appName("DataPulse-Localhost-Test")
    .config("spark.driver.host", "127.0.0.1")
    .config("spark.driver.bindAddress", "127.0.0.1")
    .config("spark.python.worker.reuse", "false")
    .getOrCreate()
)

try:
    # Execute a Python transformation inside Spark.
    result = (
        spark.sparkContext
        .parallelize([1, 2, 3], 1)
        .map(lambda number: number * 2)
        .collect()
    )

    print("DataPulse worker test successful!")
    print("Result:", result)

finally:
    # Stop Spark after the test.
    spark.stop()
