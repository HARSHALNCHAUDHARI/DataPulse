
import os
import sys

from pyspark.sql import SparkSession

# Set the Python executable for Spark workers.
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

# Start a minimal Spark session.
spark = (
    SparkSession.builder
    .master("local[1]")
    .appName("DataPulse-Config-Check")
    .config("spark.pyspark.python", sys.executable)
    .config("spark.pyspark.driver.python", sys.executable)
    .getOrCreate()
)

try:
    # Print the actual Python executable configured in Spark.
    print("\n--- Python Configuration ---")
    print("System Python:", sys.executable)
    print("Spark Python:", spark.sparkContext.pythonExec)
    print("Spark Config:", spark.conf.get("spark.pyspark.python"))
    print("Worker Environment:", os.environ.get("PYSPARK_PYTHON"))

    # Verify that JVM-side Spark operations still work.
    print("\n--- JVM Test ---")
    spark.range(1, 4).show()

finally:
    # Stop Spark cleanly.
    spark.stop()
