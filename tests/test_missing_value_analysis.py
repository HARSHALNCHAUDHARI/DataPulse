
# ==============================================
# DataPulse - Missing Value Analysis Tests
# Phase 1: Production-Linked Unit Testing
# ==============================================

import sys
from pathlib import Path
import unittest

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    IntegerType
)

# Locate the DataPulse project root.
PROJECT_ROOT = Path(__file__).resolve().parent.parent

# Add src directory to Python import path.
sys.path.insert(0, str(PROJECT_ROOT / "src"))

# Import the real production function.
from data_profiler import build_missing_condition


class TestMissingValueAnalysis(unittest.TestCase):

    @classmethod
    def setUpClass(cls):

        # Create a local Spark session for unit testing.
        cls.spark = (
            SparkSession.builder
            .master("local[2]")
            .appName("DataPulse-MissingValue-Tests")
            .getOrCreate()
        )

        # Reduce unnecessary Spark console messages.
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):

        # Stop the Spark session after testing.
        cls.spark.stop()

    def test_missing_value_edge_cases(self):

        # Define the test DataFrame schema.
        schema = StructType([
            StructField("name", StringType(), True),
            StructField("amount", DoubleType(), True),
            StructField("quantity", IntegerType(), True)
        ])

        # Prepare records covering all missing-value edge cases.
        data = [
            (None, 10.5, 1),
            ("", float("nan"), 0),
            ("   ", 0.0, 5),
            ("Harshal", 25.5, 10)
        ]

        # Create a small Spark DataFrame.
        df = self.spark.createDataFrame(data, schema)

        # Build missing-value aggregation expressions.
        missing_expressions = []

        for field in df.schema.fields:

            # Use the same function as the actual profiler.
            missing_condition = build_missing_condition(field)

            # Count missing values for this column.
            missing_expressions.append(
                F.sum(
                    F.when(
                        missing_condition, 1
                    ).otherwise(0)
                ).alias(field.name)
            )

        # Execute missing-value counts.
        result = (
            df.agg(*missing_expressions)
            .first()
            .asDict()
        )

        # Check NULL, empty and whitespace-only strings.
        self.assertEqual(result["name"], 3)

        # Check NaN detection in floating-point columns.
        self.assertEqual(result["amount"], 1)

        # Check that numeric zero is not missing.
        self.assertEqual(result["quantity"], 0)

        # Check the total number of test records.
        self.assertEqual(df.count(), 4)


if __name__ == "__main__":

    # Execute all tests.
    unittest.main()
