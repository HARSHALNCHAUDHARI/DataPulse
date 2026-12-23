"""Fair Spark/Pandas benchmark over identical deterministic Parquet samples.

PyArrow creates one bounded prefix sample per target size. Both Spark and
Pandas read that exact sample, so their row sets are identical. The source
Parquet is read-only and is never modified.
"""
import argparse
import json
import os
import platform
import statistics
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from pyspark.sql import SparkSession, functions as F

try:
    import psutil
except ImportError:
    psutil = None

ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "data" / "raw" / "fhvhv_tripdata_2026-10.parquet"
OUTPUT = ROOT / "reports" / "spark_pandas_benchmark.json"
SIZES = (100_000, 1_000_000, 10_000_000)


def process_tree_rss_mb():
    """Return parent plus child-process RSS (includes local Spark JVM if visible)."""
    if psutil is None:
        return None
    process = psutil.Process(os.getpid())
    total = process.memory_info().rss
    try:
        for child in process.children(recursive=True):
            try:
                total += child.memory_info().rss
            except (psutil.NoSuchProcess, psutil.AccessDenied):
                pass
    except (psutil.NoSuchProcess, psutil.AccessDenied):
        pass
    return round(total / (1024 * 1024), 2)


def create_prefix_sample(source, destination, target_rows, batch_size=131072):
    """Stream the first target_rows of trip_miles to a compact sample Parquet."""
    parquet = pq.ParquetFile(source)
    if "trip_miles" not in parquet.schema.names:
        raise ValueError("Source Parquet does not contain trip_miles.")
    schema = pa.schema([parquet.schema_arrow.field("trip_miles")])
    written = 0
    writer = pq.ParquetWriter(destination, schema, compression="snappy")
    try:
        for batch in parquet.iter_batches(batch_size=batch_size, columns=["trip_miles"]):
            remaining = target_rows - written
            if remaining <= 0:
                break
            if batch.num_rows > remaining:
                batch = batch.slice(0, remaining)
            writer.write_batch(batch)
            written += batch.num_rows
            if written >= target_rows:
                break
    finally:
        writer.close()
    if written < target_rows:
        raise ValueError(f"Requested {target_rows:,} rows but source only supplied {written:,}.")
    return written


def timed(function):
    start = time.perf_counter()
    value = function()
    return round(time.perf_counter() - start, 4), value


def spark_work(spark, sample_path):
    frame = spark.read.parquet(str(sample_path))
    start_rss = process_tree_rss_mb()
    read_count_seconds, row_count = timed(frame.count)
    aggregation_seconds, stats = timed(lambda: frame.agg(
        F.avg("trip_miles").alias("avg_trip_miles"),
        F.sum(F.col("trip_miles").isNull().cast("long")).alias("null_trip_miles")
    ).first().asDict())
    end_rss = process_tree_rss_mb()
    frame.unpersist()
    return {
        "read_and_count_seconds": read_count_seconds,
        "aggregation_seconds": aggregation_seconds,
        "actual_rows": int(row_count),
        "metrics": {"avg_trip_miles": float(stats["avg_trip_miles"] or 0.0),
                    "null_trip_miles": int(stats["null_trip_miles"] or 0)},
        "process_tree_rss_before_mb": start_rss,
        "process_tree_rss_after_mb": end_rss
    }


def pandas_work(sample_path):
    start_rss = process_tree_rss_mb()
    read_seconds, frame = timed(lambda: pd.read_parquet(sample_path, columns=["trip_miles"], engine="pyarrow"))
    aggregation_seconds, stats = timed(lambda: {
        "avg_trip_miles": float(frame["trip_miles"].mean()),
        "null_trip_miles": int(frame["trip_miles"].isna().sum())
    })
    end_rss = process_tree_rss_mb()
    row_count = len(frame)
    del frame
    return {
        "read_seconds": read_seconds,
        "aggregation_seconds": aggregation_seconds,
        "actual_rows": int(row_count),
        "metrics": stats,
        "process_tree_rss_before_mb": start_rss,
        "process_tree_rss_after_mb": end_rss,
        "status": "completed"
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repeats", type=int, default=3, help="Timed repetitions per size (default: 3).")
    parser.add_argument("--sizes", nargs="+", type=int, default=list(SIZES), help="Optional benchmark sizes.")
    args = parser.parse_args()
    if args.repeats < 1 or any(size < 1 for size in args.sizes):
        raise ValueError("Repeats and row counts must be positive integers.")
    if not SOURCE.exists():
        raise FileNotFoundError(f"Benchmark source not found: {SOURCE}")

    spark = (SparkSession.builder.master("local[4]")
             .appName("DataPulse-Spark-Pandas-Benchmark")
             .config("spark.driver.memory", "6g")
             .config("spark.sql.shuffle.partitions", "48").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    results = []
    try:
        with tempfile.TemporaryDirectory(prefix="datapulse_benchmark_") as temp_dir:
            for size in args.sizes:
                sample_path = Path(temp_dir) / f"sample_{size}.parquet"
                sample_seconds, actual_rows = timed(lambda: create_prefix_sample(SOURCE, sample_path, size))
                spark_runs, pandas_runs = [], []
                for repetition in range(args.repeats):
                    # Alternate engine order to reduce systematic warm-cache bias.
                    if repetition % 2 == 0:
                        spark_runs.append(spark_work(spark, sample_path))
                        pandas_runs.append(pandas_work(sample_path))
                    else:
                        pandas_runs.append(pandas_work(sample_path))
                        spark_runs.append(spark_work(spark, sample_path))
                spark_read = [r["read_and_count_seconds"] for r in spark_runs]
                spark_agg = [r["aggregation_seconds"] for r in spark_runs]
                pandas_read = [r["read_seconds"] for r in pandas_runs]
                pandas_agg = [r["aggregation_seconds"] for r in pandas_runs]
                results.append({
                    "target_rows": size,
                    "actual_rows": actual_rows,
                    "sample_creation_seconds": sample_seconds,
                    "repeats": args.repeats,
                    "spark": {
                        "read_and_count_seconds_runs": spark_read,
                        "aggregation_seconds_runs": spark_agg,
                        "median_read_and_count_seconds": round(statistics.median(spark_read), 4),
                        "median_aggregation_seconds": round(statistics.median(spark_agg), 4),
                        "last_run_metrics": spark_runs[-1]["metrics"],
                        "rss_before_mb": spark_runs[-1]["process_tree_rss_before_mb"],
                        "rss_after_mb": spark_runs[-1]["process_tree_rss_after_mb"]
                    },
                    "pandas": {
                        "read_seconds_runs": pandas_read,
                        "aggregation_seconds_runs": pandas_agg,
                        "median_read_seconds": round(statistics.median(pandas_read), 4),
                        "median_aggregation_seconds": round(statistics.median(pandas_agg), 4),
                        "last_run_metrics": pandas_runs[-1]["metrics"],
                        "rss_before_mb": pandas_runs[-1]["process_tree_rss_before_mb"],
                        "rss_after_mb": pandas_runs[-1]["process_tree_rss_after_mb"],
                        "status": "completed"
                    },
                    "same_sample_verified": spark_runs[-1]["actual_rows"] == pandas_runs[-1]["actual_rows"] == size
                })

        report = {
            "report_name": "DataPulse Spark versus Pandas Benchmark",
            "generated_at_utc": datetime.now(timezone.utc).isoformat(),
            "source": str(SOURCE),
            "benchmark_column": "trip_miles",
            "environment": {
                "os": platform.platform(), "python": platform.python_version(),
                "pandas": pd.__version__, "pyarrow": pa.__version__, "spark": spark.version,
                "cpu_count": os.cpu_count(), "spark_master": "local[4]",
                "psutil_available": psutil is not None
            },
            "results": results,
            "methodology": "A deterministic prefix sample for each target size is streamed once to a temporary Parquet file. Spark and Pandas both read that exact same sample and compute average trip_miles and null count. Timings are repeated and medians are reported. Sample creation time is reported separately and excluded from engine timings.",
            "caveats": [
                "Results describe this machine and this workload; they are not universal engine rankings.",
                "Process-tree RSS is sampled before and after each run, not a continuous peak-memory measurement.",
                "Spark startup/JVM warm-up and operating-system file cache can affect timings; compare medians and retain environment details.",
                "Temporary sample files are deleted automatically when the script exits.",
                "The raw source Parquet is read-only and never overwritten."
            ],
            "status": "completed" if all(item["same_sample_verified"] for item in results) else "verification_failed"
        }
        OUTPUT.parent.mkdir(parents=True, exist_ok=True)
        OUTPUT.write_text(json.dumps(report, indent=2), encoding="utf-8")
        print("DATAPULSE SPARK VS PANDAS BENCHMARK COMPLETED")
        for item in results:
            print(f"{item['target_rows']:,} rows | Spark median: {item['spark']['median_read_and_count_seconds'] + item['spark']['median_aggregation_seconds']:.4f}s | Pandas median: {item['pandas']['median_read_seconds'] + item['pandas']['median_aggregation_seconds']:.4f}s")
        print(f"Report saved: {OUTPUT}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
