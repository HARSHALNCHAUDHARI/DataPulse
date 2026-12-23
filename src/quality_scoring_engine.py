"""DataPulse v3 explainable quality scoring engine.

Implements the presentation's model:
- Column score = weighted average of applicable quality dimensions.
- Dataset score = arithmetic mean of column scores.

The engine reads the existing Phase 1/2 JSON reports. It does not rescan or
modify the raw Parquet dataset. Missing evidence is marked not_applicable,
not silently treated as a perfect score.
"""
import json
from pathlib import Path
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[1]
REPORTS = ROOT / "reports"
CONFIG_PATH = ROOT / "config" / "quality_scoring.json"
OUTPUT = REPORTS / "quality_score_report.json"
DIMENSIONS = ("completeness", "uniqueness", "validity", "consistency")


def load_json(path):
    with path.open("r", encoding="utf-8") as handle:
        return json.load(handle)


def safe_pct(value):
    return max(0.0, min(100.0, float(value or 0.0)))


def main():
    cfg = load_json(CONFIG_PATH)
    quality = load_json(REPORTS / "data_quality_report.json")
    classified = load_json(REPORTS / "classified_quality_report.json")
    composite_report = load_json(REPORTS / "composite_key_analysis_report.json")
    composite = composite_report["composite_key_analysis"]

    weights = {name: float(cfg["weights"][name]) for name in DIMENSIONS}
    if any(value < 0 for value in weights.values()) or abs(sum(weights.values()) - 1.0) > 1e-9:
        raise ValueError("Configured scoring weights must be non-negative and sum to 1.0.")

    total_records = int(quality["dataset"]["total_records"])
    completeness_summary = quality["quality_dimensions"]["completeness"]["missing_value_summary"]
    all_findings = classified.get("findings", [])
    excluded = set(cfg.get("excluded_from_automatic_penalty", []))
    composite_columns = set(cfg.get("composite_key_columns", []))

    # Index findings by exact issue name. The maps below are explicit, reviewable
    # business-rule mappings rather than fuzzy guesses based on text.
    issue_findings = {}
    for finding in all_findings:
        issue_findings.setdefault(finding.get("issue", ""), []).append(finding)

    # Dataset-level composite-key uniqueness proxy.
    duplicate_excess = int(composite.get("duplicate_excess_records", 0))
    uniqueness_penalty_pct = (100.0 * duplicate_excess / total_records) if total_records else 0.0
    composite_key_score = safe_pct(100.0 - uniqueness_penalty_pct)

    # Build evidence-backed column dimensions.
    column_scores = {}
    for column, completeness in completeness_summary.items():
        dimensions = {"completeness": safe_pct(completeness.get("completeness_percentage", 100.0))}
        evidence = {
            "missing_count": int(completeness.get("missing_count", 0)),
            "non_missing_count": int(completeness.get("non_missing_count", 0))
        }

        # The shared composite-key score is attributed to each key member only
        # as a key-constraint score. The report explicitly labels this scope.
        if column in composite_columns:
            dimensions["uniqueness"] = composite_key_score
            evidence["uniqueness_scope"] = "configured_composite_key_constraint"
            evidence["composite_key_duplicate_excess_records"] = duplicate_excess

        validity_issues = cfg.get("validity_issue_map", {}).get(column, [])
        validity_rates = [
            float(f.get("affected_percentage", 0.0))
            for issue in validity_issues
            for f in issue_findings.get(issue, [])
            if f.get("category") == "validity" and issue not in excluded
        ]
        if validity_issues:
            max_rate = max(validity_rates, default=0.0)
            dimensions["validity"] = safe_pct(100.0 - max_rate)
            evidence["validity_rule_names"] = validity_issues
            evidence["max_validity_rule_hit_percentage"] = round(max_rate, 6)

        consistency_issues = cfg.get("consistency_issue_map", {}).get(column, [])
        consistency_rates = [
            float(f.get("affected_percentage", 0.0))
            for issue in consistency_issues
            for f in issue_findings.get(issue, [])
            if f.get("category") == "consistency" and issue not in excluded
        ]
        if consistency_issues:
            max_rate = max(consistency_rates, default=0.0)
            dimensions["consistency"] = safe_pct(100.0 - max_rate)
            evidence["consistency_rule_names"] = consistency_issues
            evidence["max_consistency_rule_hit_percentage"] = round(max_rate, 6)

        applicable_weight = sum(weights[name] for name in dimensions)
        column_score = (
            sum(dimensions[name] * weights[name] for name in dimensions) / applicable_weight
            if applicable_weight else None
        )
        column_scores[column] = {
            "score": round(column_score, 4) if column_score is not None else None,
            "dimensions": {name: round(value, 4) for name, value in dimensions.items()},
            "not_applicable_dimensions": [name for name in DIMENSIONS if name not in dimensions],
            "applicable_weight_total": round(applicable_weight, 4),
            "evidence": evidence
        }

    # Dataset dimension scores are averages of the applicable column scores for
    # each dimension. The dataset score itself is the mean of column scores.
    dataset_dimension_scores = {}
    for dimension in DIMENSIONS:
        values = [entry["dimensions"][dimension] for entry in column_scores.values()
                  if dimension in entry["dimensions"]]
        dataset_dimension_scores[dimension] = round(sum(values) / len(values), 4) if values else None

    eligible_column_scores = [entry["score"] for entry in column_scores.values() if entry["score"] is not None]
    overall = sum(eligible_column_scores) / len(eligible_column_scores) if eligible_column_scores else 0.0

    report = {
        "report_name": "DataPulse Explainable Quality Score Report",
        "version": "3.0",
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "dataset": quality["dataset"],
        "scoring_policy": {
            "scale": "0-100; higher is better",
            "weights": weights,
            "column_aggregation": "Weighted average of applicable dimensions; applicable weights are renormalised when a dimension has no defensible column-level evidence.",
            "dataset_aggregation": "Arithmetic mean of all non-null column scores, matching the project presentation.",
            "column_uniqueness_policy": cfg.get("column_uniqueness_policy"),
            "excluded_rules": sorted(excluded)
        },
        "weights": weights,
        "dataset_dimension_scores": dataset_dimension_scores,
        "overall_dataset_score": round(overall, 4),
        "column_scores": column_scores,
        "summary": {
            "columns_scored": len(eligible_column_scores),
            "columns_with_all_four_dimensions": sum(1 for x in column_scores.values() if all(d in x["dimensions"] for d in DIMENSIONS)),
            "columns_with_completeness_only": sum(1 for x in column_scores.values() if list(x["dimensions"]) == ["completeness"]),
            "composite_key_columns": sorted(composite_columns),
            "composite_key_duplicate_groups": int(composite.get("duplicate_key_groups", 0)),
            "composite_key_duplicate_excess_records": duplicate_excess
        },
        "methodology": {
            "completeness": "100 minus measured missing percentage for each column.",
            "uniqueness": "The configured composite-key duplicate-excess rate is used as a shared key-constraint score on its member columns; it is not an individual-column uniqueness claim.",
            "validity": "100 minus the maximum affected percentage among explicitly mapped validity rules for that column; overlapping rule counts are not summed.",
            "consistency": "100 minus the maximum affected percentage among explicitly mapped consistency rules for that column; WAV match/request is excluded pending business-definition verification.",
            "column_score": "Weighted average of applicable, evidence-backed dimensions; unavailable dimensions are explicitly marked not applicable.",
            "dataset_score": "Arithmetic mean of the available column scores, as specified in DataPulse_Presentation(1).pptx.",
            "limitations": [
                "Rule findings are investigation candidates, not confirmed defects.",
                "Composite-key uniqueness is a proxy and is attributed to key-member columns only as a shared constraint score.",
                "Columns without configured validity or consistency rules have those dimensions marked not applicable.",
                "IQR outliers are not automatically treated as invalid values.",
                "The score is an explainable operational indicator, not a probability of correctness or ground-truth-calibrated metric."
            ]
        },
        "status": "provisional_rule_validation_required"
    }
    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    OUTPUT.write_text(json.dumps(report, indent=2), encoding="utf-8")
    print("DATAPULSE QUALITY SCORING V3 COMPLETED")
    print(f"Columns scored: {len(column_scores)}")
    for dimension, score in dataset_dimension_scores.items():
        shown = f"{score:.4f}" if score is not None else "N/A"
        print(f"{dimension.title():14} {shown}")
    print(f"Dataset score (mean column score): {overall:.4f}/100")
    print(f"Report saved: {OUTPUT}")


if __name__ == "__main__":
    main()
