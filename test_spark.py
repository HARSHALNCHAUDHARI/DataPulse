
from src.spark_session import get_spark_session

# Initialize Spark
spark = get_spark_session()

# Display Spark information
print("DataPulse Spark Engine Started!")
print("Spark Version:", spark.version)
print("Application Name:", spark.sparkContext.appName)

# Create a small sample DataFrame
data = [
    (1, "Customer A", 120.50),
    (2, "Customer B", 250.75),
    (3, "Customer C", 180.00)
]

columns = ["customer_id", "customer_name", "trip_amount"]

df = spark.createDataFrame(data, columns)

# Display sample records
df.show()

# Stop Spark session
spark.stop()
