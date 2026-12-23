
import sys
import os

from pyspark.sql import SparkSession

# Use the currently active virtual environment's Python.
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

# Start a local Spark session.
spark = (
    SparkSession.builder
    .master("local[1]")
    .appName("DataPulse-Worker-Check")
    .config("spark.pyspark.python", sys.executable)
    .getOrCreate()
)

try:
    # Execute a simple Python operation on a Spark worker.
    result = (
        spark.sparkContext
        .parallelize([1, 2, 3], 1)
        .map(lambda number: number + 10)
        .collect()
    )

    print("Python worker test passed!")
    print("Result:", result)

except Exception as error:
    print("Python worker test failed!")
    print("Error:", error)

finally:
    # Always stop Spark after the test.
    spark.stop()
