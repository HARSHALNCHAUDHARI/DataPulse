
import os
import sys
import faulthandler

# Enable Python crash diagnostics.
faulthandler.enable()

# Use the current virtual environment.
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pyspark.sql import SparkSession

print("Python:", sys.executable, flush=True)

# Start Spark with worker debugging enabled.
spark = (
    SparkSession.builder
    .master("local[1]")
    .appName("DataPulse-Worker-Diagnostic")
    .config("spark.driver.host", "127.0.0.1")
    .config("spark.driver.bindAddress", "127.0.0.1")
    .config("spark.python.worker.faulthandler.enabled", "true")
    .config("spark.python.worker.reuse", "false")
    .config("spark.python.use.daemon", "false")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("INFO")

try:
    # Run a very simple Python task.
    result = spark.sparkContext.parallelize([1], 1).map(
        lambda x: x + 1
    ).collect()

    print("Worker result:", result, flush=True)

except Exception:
    import traceback
    traceback.print_exc()

finally:
    spark.stop()
