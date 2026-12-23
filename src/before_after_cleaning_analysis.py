"""DataPulse v3 before/after comparison using identical column-score rules.

Both source and cleaned Parquet are read-only. The dataset score is the mean
of column scores, and each column score is a weighted average of applicable
four quality dimensions, matching the project presentation and scoring engine.
"""
import json
from datetime import datetime, timezone
from pathlib import Path
from pyspark.sql import functions as F
from spark_session import get_spark_session

ROOT = Path(__file__).resolve().parents[1]
REPORTS = ROOT / "reports"
RAW = ROOT / "data" / "raw" / "fhvhv_tripdata_2026-10.parquet"
CLEANED = ROOT / "data" / "processed" / "fhvhv_tripdata_2026-10_cleaned"
CONFIG = ROOT / "config" / "quality_scoring.json"
OUTPUT = REPORTS / "before_after_cleaning_report.json"
DIMENSIONS = ("completeness", "uniqueness", "validity", "consistency")


def load_json(path):
    if not path.is_file():
        raise FileNotFoundError(f"Required file not found: {path}")
    return json.loads(path.read_text(encoding="utf-8"))


def missing_condition(column, data_type):
    value = F.col(column)
    condition = value.isNull()
    if data_type in ("float", "double"):
        condition = condition | F.isnan(value)
    if data_type == "string":
        condition = condition | (F.length(F.trim(value)) == 0)
    return condition


def score_dataset(df, cfg, weights, label):
    total = df.count()
    if total == 0:
        raise ValueError(f"{label} dataset contains no rows.")
    columns = df.columns
    types = {field.name: field.dataType.simpleString() for field in df.schema.fields}

    # One aggregation computes missing counts for all columns.
    missing_exprs = [F.sum(missing_condition(c, types[c]).cast("long")).alias(c) for c in columns]
    missing_counts = df.agg(*missing_exprs).first().asDict()

    # Composite-key uniqueness proxy, matching the configured key definition.
    key_columns = cfg["composite_key_columns"]
    absent = [c for c in key_columns if c not in columns]
    if absent:
        raise ValueError(f"{label} dataset is missing composite-key columns: {absent}")
    complete = df.filter(F.expr(" AND ".join(f"`{c}` IS NOT NULL" for c in key_columns)))
    analysed = complete.count()
    duplicate_groups = (complete.groupBy(*key_columns).count().filter(F.col("count") > 1))
    dup = duplicate_groups.agg(F.sum(F.col("count") - 1).alias("excess"),
                               F.count(F.lit(1)).alias("groups")).first().asDict()
    duplicate_excess = int(dup.get("excess") or 0)
    uniqueness_score = max(0.0, 100.0 * (1.0 - duplicate_excess / total))

    # Explicit mapped validation rules; do not add overlapping rule rates.
    rule_conditions = {
        "Zero trip distance": F.col("trip_miles") == 0,
        "Negative trip distance": F.col("trip_miles") < 0,
        "Zero trip duration": F.col("trip_time") == 0,
        "Negative trip duration": F.col("trip_time") < 0,
        "Trip duration exceeds 2 hours": F.col("trip_time") > 7200,
        "Negative passenger fare": F.col("base_passenger_fare") < 0,
        "Negative driver payment": F.col("driver_pay") < 0,
        "Pickup before request": F.col("pickup_datetime") < F.col("request_datetime"),
        "Request before on-scene time": F.col("request_datetime") > F.col("on_scene_datetime"),
        "Pickup before on-scene time": F.col("pickup_datetime") < F.col("on_scene_datetime"),
        "On-scene time before pickup": F.col("on_scene_datetime") > F.col("pickup_datetime"),
        "Duration mismatch above 5 minutes": F.abs(
            F.unix_timestamp("dropoff_datetime") - F.unix_timestamp("pickup_datetime") - F.col("trip_time")
        ) > 300,
    }
    relevant = set()
    for names in cfg.get("validity_issue_map", {}).values():
        relevant.update(names)
    for names in cfg.get("consistency_issue_map", {}).values():
        relevant.update(names)
    rule_conditions = {name: condition for name, condition in rule_conditions.items() if name in relevant}
    rule_exprs = [F.sum(condition.cast("long")).alias(name) for name, condition in rule_conditions.items()]
    rule_counts = df.agg(*rule_exprs).first().asDict() if rule_exprs else {}
    rule_rates = {name: 100.0 * int(rule_counts.get(name) or 0) / total for name in rule_conditions}

    column_scores = {}
    for column in columns:
        dims = {"completeness": max(0.0, 100.0 * (1.0 - int(missing_counts.get(column) or 0) / total))}
        evidence = {"missing_count": int(missing_counts.get(column) or 0)}
        if column in key_columns:
            dims["uniqueness"] = uniqueness_score
            evidence["uniqueness_scope"] = "configured_composite_key_constraint"
            evidence["composite_key_duplicate_excess_records"] = duplicate_excess
        validity_names = cfg.get("validity_issue_map", {}).get(column, [])
        if validity_names:
            rate = max((rule_rates.get(name, 0.0) for name in validity_names), default=0.0)
            dims["validity"] = max(0.0, 100.0 - rate)
            evidence["max_validity_rule_hit_percentage"] = round(rate, 6)
        consistency_names = cfg.get("consistency_issue_map", {}).get(column, [])
        if consistency_names:
            rate = max((rule_rates.get(name, 0.0) for name in consistency_names), default=0.0)
            dims["consistency"] = max(0.0, 100.0 - rate)
            evidence["max_consistency_rule_hit_percentage"] = round(rate, 6)
        applicable_weight = sum(weights[name] for name in dims)
        score = sum(dims[name] * weights[name] for name in dims) / applicable_weight
        column_scores[column] = {"score": score, "dimensions": dims, "evidence": evidence}

    dataset_dims = {}
    for dimension in DIMENSIONS:
        vals = [x["dimensions"][dimension] for x in column_scores.values() if dimension in x["dimensions"]]
        dataset_dims[dimension] = sum(vals) / len(vals) if vals else None
    overall = sum(x["score"] for x in column_scores.values()) / len(column_scores)
    return {
        "records": total, "columns": len(columns), "missing_cells": sum(int(v or 0) for v in missing_counts.values()),
        "composite_key_records_analysed": analysed, "composite_key_duplicate_groups": int(dup.get("groups") or 0),
        "composite_key_duplicate_excess_records": duplicate_excess,
        "dimension_scores": {k: round(v, 4) if v is not None else None for k, v in dataset_dims.items()},
        "overall_score": round(overall, 4),
        "column_scores": {k: {"score": round(v["score"], 4), "dimensions": {d: round(s, 4) for d, s in v["dimensions"].items()}, "evidence": v["evidence"]} for k, v in column_scores.items()},
        "rule_hit_counts": {k: int(v or 0) for k, v in rule_counts.items()},
    }


def main():
    cfg = load_json(CONFIG)
    baseline = load_json(REPORTS / "quality_score_report.json")
    weights = {name: float(cfg["weights"][name]) for name in DIMENSIONS}
    if abs(sum(weights.values()) - 1.0) > 1e-9:
        raise ValueError("Scoring weights must sum to 1.0.")
    if not RAW.exists():
        raise FileNotFoundError(f"Raw dataset not found: {RAW}")
    if not CLEANED.exists():
        raise FileNotFoundError(f"Cleaned dataset not found: {CLEANED}. Run cleaning_pipeline.py first.")

    spark = get_spark_session()
    try:
        raw_df = spark.read.parquet(str(RAW))
        cleaned_df = spark.read.parquet(str(CLEANED))
        print("Analysing original raw dataset with the v3 column scoring rules...")
        before = score_dataset(raw_df, cfg, weights, "Original")
        print("Analysing cleaned dataset with the same v3 scoring rules...")
        after = score_dataset(cleaned_df, cfg, weights, "Cleaned")
        report = {
            "report_name": "DataPulse Before and After Cleaning Quality Comparison",
            "version": "3.0",
            "generated_at_utc": datetime.now(timezone.utc).isoformat(),
            "dataset": baseline.get("dataset", {}),
            "scoring_method": "Both datasets are rescored using v3 column scores: weighted average of applicable dimensions per column, then arithmetic mean of column scores for the dataset.",
            "weights": weights,
            "before": {"dimension_scores": before["dimension_scores"], "overall_score": before["overall_score"], "metrics": before},
            "after": {"dimension_scores": after["dimension_scores"], "overall_score": after["overall_score"], "metrics": after},
            "change": {
                "dimension_score_points": {name: round((after["dimension_scores"][name] or 0) - (before["dimension_scores"][name] or 0), 4) for name in DIMENSIONS},
                "overall_score_points": round(after["overall_score"] - before["overall_score"], 4),
                "records_removed": before["records"] - after["records"]
            },
            "baseline_reconciliation": {
                "saved_v3_score": baseline.get("overall_dataset_score"),
                "recomputed_raw_score": before["overall_score"],
                "difference": round(before["overall_score"] - float(baseline.get("overall_dataset_score", before["overall_score"])), 4),
                "note": "The saved score report and before/after report should use the same scoring config and source findings. Investigate any difference before publication."
            },
            "limitations": [
                "Raw data is read-only and never overwritten.",
                "Composite-key uniqueness is a proxy, not proof of duplicate business events.",
                "Validity and consistency findings are investigation candidates, not confirmed defects.",
                "WAV match/request is excluded pending official TLC business-definition verification.",
                "A no-change result is valid when the conservative cleaning rules do not affect measured quality indicators."
            ],
            "status": "completed_provisional_apples_to_apples_comparison"
        }
        OUTPUT.write_text(json.dumps(report, indent=2), encoding="utf-8")
        print("DATAPULSE V3 BEFORE-AND-AFTER ANALYSIS COMPLETED")
        print(f"Original records: {before['records']:,}")
        print(f"Cleaned records:  {after['records']:,}")
        print(f"Before score: {before['overall_score']:.4f}/100")
        print(f"After score:  {after['overall_score']:.4f}/100")
        print(f"Change:       {after['overall_score'] - before['overall_score']:+.4f} points")
        print(f"Report saved: {OUTPUT}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
