
import os
import sys

from pyspark.sql import SparkSession


def get_spark_session():
    """
    Create and return a Spark session for DataPulse.
    """

    # Force Spark workers to use the active Python environment.
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

    # Create Spark session.
    spark = (
        SparkSession.builder
        .master("local[4]")
        .appName("DataPulse")
        .config("spark.driver.memory", "6g")
        .config("spark.sql.shuffle.partitions", "48")
        .config("spark.pyspark.python", sys.executable)
        .config("spark.pyspark.driver.python", sys.executable)
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    print("Python Interpreter:", sys.executable)
    print("Spark Version:", spark.version)

    return spark
