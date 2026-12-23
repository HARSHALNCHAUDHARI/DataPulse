import os
import sys

from pyspark.sql import SparkSession

# Set the correct Python interpreter for Spark workers.
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

# Start Spark using only one local worker.
spark = (
    SparkSession.builder
    .master("local[1]")
    .appName("DataPulse-Minimal-Worker-Test")
    .config("spark.pyspark.python", sys.executable)
    .config("spark.python.worker.reuse", "true")
    .getOrCreate()
)

try:
    # Execute a simple Python function inside a Spark worker.
    result = (
        spark.sparkContext
        .parallelize([1, 2, 3], 1)
        .map(lambda number: number + 10)
        .collect()
    )

    # Display the result.
    print("Worker execution successful!")
    print("Result:", result)

finally:
    # Stop Spark.
    spark.stop()