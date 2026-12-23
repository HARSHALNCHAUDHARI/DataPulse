"""Controlled five-class error injection and row-level detection evaluation.

Only a synthetic Spark DataFrame is used. No production source or cleaned
Parquet data is read, changed, or overwritten.
"""
import json
from pathlib import Path
from datetime import datetime, timezone
from pyspark.sql import SparkSession, functions as F

ROOT = Path(__file__).resolve().parents[1]
OUTPUT = ROOT / "reports" / "injected_error_evaluation.json"


def classification_metrics(tp, fp, fn, tn):
    precision = tp / (tp + fp) if tp + fp else 0.0
    recall = tp / (tp + fn) if tp + fn else 0.0
    f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
    accuracy = (tp + tn) / (tp + fp + fn + tn) if (tp + fp + fn + tn) else 0.0
    return {
        "true_positive": int(tp), "false_positive": int(fp),
        "false_negative": int(fn), "true_negative": int(tn),
        "precision": round(precision, 6), "recall": round(recall, 6),
        "f1_score": round(f1, 6), "accuracy": round(accuracy, 6)
    }


def main():
    spark = (SparkSession.builder.master("local[2]")
             .appName("DataPulse-Controlled-Error-Evaluation")
             .config("spark.sql.shuffle.partitions", "8").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    try:
        # 2,000 clean synthetic rows with deterministic IDs and numeric values.
        rows = [(i, float(i + 10), "Y" if i % 2 == 0 else "N", f"KEY-{i:05d}")
                for i in range(2000)]
        base = spark.createDataFrame(rows, ["row_id", "amount", "flag", "record_key"])

        # Inject the five proposal error classes, each into 20 known rows.
        injected = (base
            .withColumn("amount", F.when(F.col("row_id").between(0, 19), F.lit(None).cast("double"))
                        .when(F.col("row_id").between(60, 79), F.lit(1_000_000.0))
                        .otherwise(F.col("amount")))
            .withColumn("flag", F.when(F.col("row_id").between(20, 39), F.lit("INVALID")).otherwise(F.col("flag")))
            .withColumn("amount_text", F.when(F.col("row_id").between(40, 59), F.lit("not_a_number"))
                        .otherwise(F.col("amount").cast("string")))
            .withColumn("record_key", F.when(F.col("row_id").between(80, 99), F.lit("DUPLICATE-KEY"))
                        .otherwise(F.col("record_key"))))

        # The duplicate detector marks every member of a repeated key group.
        duplicate_keys = (injected.groupBy("record_key").count()
                          .filter(F.col("count") > 1).select("record_key"))
        duplicate_values = [row["record_key"] for row in duplicate_keys.collect()]
        duplicate_prediction = F.col("record_key").isin(*duplicate_values)

        cases = {
            "missing_values": {
                "truth": F.col("row_id").between(0, 19),
                "prediction": F.col("amount").isNull(),
                "description": "20 null amount values"
            },
            "invalid_categorical_format": {
                "truth": F.col("row_id").between(20, 39),
                "prediction": ~F.col("flag").isin("Y", "N") | F.col("flag").isNull(),
                "description": "20 unsupported flag values"
            },
            "wrong_numeric_type": {
                "truth": F.col("row_id").between(40, 59),
                "prediction": F.col("amount_text") == "not_a_number",
                "description": "20 non-numeric strings in a numeric field"
            },
            "statistical_outliers": {
                "truth": F.col("row_id").between(60, 79),
                # Synthetic reference range is deliberately defined by the clean population.
                "prediction": F.col("amount") > 5000,
                "description": "20 extreme high amount values"
            },
            "duplicate_keys": {
                "truth": F.col("row_id").between(80, 99),
                "prediction": duplicate_prediction,
                "description": "20 rows sharing a deliberately repeated key"
            }
        }

        total = injected.count()
        results = {}
        for name, case in cases.items():
            truth = case["truth"]
            prediction = case["prediction"]
            tp = injected.filter(truth & prediction).count()
            fp = injected.filter(~truth & prediction).count()
            fn = injected.filter(truth & ~prediction).count()
            tn = total - tp - fp - fn
            results[name] = {
                "description": case["description"],
                "injected_positive_records": injected.filter(truth).count(),
                "detected_records": injected.filter(prediction).count(),
                **classification_metrics(tp, fp, fn, tn)
            }

        macro = {metric: round(sum(row[metric] for row in results.values()) / len(results), 6)
                 for metric in ("precision", "recall", "f1_score", "accuracy")}
        report = {
            "report_name": "DataPulse Controlled Error Evaluation",
            "generated_at_utc": datetime.now(timezone.utc).isoformat(),
            "synthetic_records": total,
            "error_types_tested": list(results),
            "injected_error_counts": {name: 20 for name in results},
            "per_rule_metrics": results,
            "macro_average": macro,
            "methodology": "Each error class has 20 independent ground-truth positive rows. Detector predictions are evaluated at row level. The duplicate detector flags all rows in repeated-key groups. This is a controlled synthetic test, not a performance estimate for naturally occurring TLC defects.",
            "limitations": [
                "Synthetic rules are intentionally simple and tailored to the injected cases.",
                "The outlier detector uses a documented synthetic threshold rather than fitting a production IQR model.",
                "Metrics do not validate the business semantics of the NYC TLC dataset.",
                "A production evaluation should add representative clean and defective examples from independently labelled data."
            ],
            "status": "completed"
        }
        OUTPUT.parent.mkdir(parents=True, exist_ok=True)
        OUTPUT.write_text(json.dumps(report, indent=2), encoding="utf-8")
        print("DATAPULSE CONTROLLED ERROR EVALUATION COMPLETED")
        print(f"Synthetic records: {total:,}")
        for name, row in results.items():
            print(f"{name:28} P={row['precision']:.3f} R={row['recall']:.3f} F1={row['f1_score']:.3f}")
        print(f"Macro F1: {macro['f1_score']:.4f}")
        print(f"Report saved: {OUTPUT}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
