
"""
DataPulse - Finding Classification and Prioritisation
Phase 2 - Milestone 5

Purpose:
1. Read the consolidated quality report.
2. Classify each finding by its quality dimension.
3. Preserve the original severity and affected-record counts.
4. Add investigation recommendations.
5. Identify overlapping findings.
6. Keep statistical anomaly candidates separate.
7. Generate a classified JSON report.

Important:
This module does not rescan the original Parquet dataset.
It only processes existing JSON reports.
"""

import json
import logging
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


# ---------------------------------------------------------
# 1. PROJECT PATHS
# ---------------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parent.parent

INPUT_REPORT = (
    PROJECT_ROOT
    / "reports"
    / "consolidated_quality_report.json"
)

OUTPUT_REPORT = (
    PROJECT_ROOT
    / "reports"
    / "classified_quality_report.json"
)


# ---------------------------------------------------------
# 2. LOGGING CONFIGURATION
# ---------------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)

logger = logging.getLogger("DataPulse-FindingClassifier")


# ---------------------------------------------------------
# 3. CLASSIFICATION CONFIGURATION
# ---------------------------------------------------------

VALID_CATEGORIES = {
    "completeness",
    "validity",
    "consistency",
    "uniqueness",
    "statistical_anomaly"
}

VALID_SEVERITIES = {
    "high",
    "medium",
    "low",
    "unclassified"
}

# Priority ranks are operational ordering labels.
# They do not change the original severity.
SEVERITY_PRIORITY = {
    "high": 1,
    "medium": 2,
    "low": 3,
    "unclassified": 4
}


# ---------------------------------------------------------
# 4. RECOMMENDATION GENERATOR
# ---------------------------------------------------------

def generate_recommendation(finding: dict) -> str:
    """
    Generate an investigation recommendation based on
    the finding category and issue description.

    Recommendations are guidance for investigation.
    They do not declare a finding to be a confirmed defect.
    """

    category = str(
        finding.get("category", "unclassified")
    ).lower()

    issue = str(
        finding.get("issue", "")
    ).lower()

    if category == "completeness":

        if "originating_base_num" in issue:
            return (
                "Investigate why originating_base_num is missing. "
                "Review source-system collection and determine "
                "whether the field is mandatory for every trip."
            )

        return (
            "Review the affected records and identify the reason "
            "for missing values. Verify the field's business "
            "requirements and source-system behaviour."
        )

    elif category == "validity":

        if "negative passenger fare" in issue:
            return (
                "Inspect negative fare records and verify whether "
                "they represent refunds, adjustments, corrections "
                "or invalid transactions."
            )

        if "negative driver payment" in issue:
            return (
                "Review negative driver payment records against "
                "payment adjustment and correction procedures."
            )

        if "zero trip distance" in issue:
            return (
                "Inspect zero-distance trips and verify whether "
                "they represent legitimate short trips, cancelled "
                "trips or recording issues."
            )

        if "zero trip duration" in issue:
            return (
                "Review zero-duration trips and compare pickup "
                "and drop-off timestamps to identify possible "
                "recording or timestamp precision issues."
            )

        if "trip duration exceeds" in issue:
            return (
                "Investigate unusually long trips and verify "
                "whether the recorded duration is reasonable "
                "for the corresponding trip."
            )

        return (
            "Inspect affected values and validate them against "
            "documented field definitions and business constraints."
        )

    elif category == "consistency":

        if "request before on-scene" in issue:
            return (
                "Review request and on-scene timestamp ordering. "
                "Confirm the expected timestamp relationship "
                "against the official field definitions."
            )

        if "pickup before request" in issue:
            return (
                "Investigate records where pickup precedes the "
                "request timestamp. Verify timestamp semantics, "
                "time zones and source-system recording behaviour."
            )

        if "on-scene time before pickup" in issue:
            return (
                "Inspect the on-scene and pickup timestamps. "
                "Verify whether the observed ordering is valid "
                "under the trip event definitions."
            )

        if "duration mismatch" in issue or "trip duration versus" in issue:
            return (
                "Compare recorded trip_time with the duration "
                "calculated from pickup and drop-off timestamps. "
                "Review the five-minute tolerance and investigate "
                "records outside it."
            )

        if "wav match without wav request" in issue:
            return (
                "Verify the relationship between wav_request_flag "
                "and wav_match_flag using official TLC definitions. "
                "Confirm whether a match without a recorded request "
                "is permitted before treating it as a defect."
            )

        return (
            "Review the related fields together and verify that "
            "their values follow the documented business rules."
        )

    elif category == "uniqueness":

        return (
            "Inspect repeated composite-key groups in the original "
            "records. Compare all available columns before deciding "
            "whether the records are genuine duplicates."
        )

    elif category == "statistical_anomaly":

        return (
            "Investigate the statistical outlier candidates using "
            "domain context and distribution characteristics. "
            "Do not automatically classify outliers as defects."
        )

    return (
        "Review the finding manually and determine the appropriate "
        "validation rule and investigation procedure."
    )


# ---------------------------------------------------------
# 5. FINDING CLASSIFICATION
# ---------------------------------------------------------

def classify_finding(
    finding: dict,
    index: int
) -> dict:
    """
    Add classification metadata to an existing finding.

    Original fields are preserved.
    """

    if not isinstance(finding, dict):
        raise ValueError(
            f"Finding at position {index} is not a dictionary."
        )

    classified = finding.copy()

    category = str(
        finding.get("category", "unclassified")
    ).lower()

    severity = str(
        finding.get("severity", "unclassified")
    ).lower()

    # Preserve unknown categories rather than silently
    # assigning them to an unrelated category.
    if category not in VALID_CATEGORIES:
        category = "unclassified"

    if severity not in VALID_SEVERITIES:
        severity = "unclassified"

    classified["finding_id"] = f"DP-F{index:03d}"

    classified["classification"] = {
        "category": category,
        "severity": severity,
        "priority_rank": SEVERITY_PRIORITY[severity],
        "classification_status": "classified",
        "finding_status": finding.get(
            "status",
            "requires_investigation"
        )
    }

    classified["investigation"] = {
        "recommendation": generate_recommendation(finding),
        "requires_manual_review": True,
        "confirmed_defect": False
    }

    # Keep overlap metadata explicit.
    overlap_group = finding.get("overlap_group")

    if overlap_group:
        classified["overlap_analysis"] = {
            "overlap_detected": True,
            "overlap_group": overlap_group,
            "overlap_note": finding.get(
                "overlap_note",
                "Affected-record counts may overlap."
            )
        }
    else:
        classified["overlap_analysis"] = {
            "overlap_detected": False,
            "overlap_group": None,
            "overlap_note": None
        }

    return classified


# ---------------------------------------------------------
# 6. SUMMARY GENERATION
# ---------------------------------------------------------

def build_summary(findings: list) -> dict:
    """
    Generate counts by category and severity.
    """

    category_counts = Counter()
    severity_counts = Counter()

    overlap_groups = {}

    for finding in findings:

        classification = finding["classification"]

        category = classification["category"]
        severity = classification["severity"]

        category_counts[category] += 1
        severity_counts[severity] += 1

        overlap = finding.get("overlap_analysis", {})

        group = overlap.get("overlap_group")

        if group:
            overlap_groups.setdefault(group, []).append(
                finding["finding_id"]
            )

    # Include all known categories, even if their count is zero.
    category_summary = {
        category: category_counts.get(category, 0)
        for category in sorted(VALID_CATEGORIES)
    }

    severity_summary = {
        severity: severity_counts.get(severity, 0)
        for severity in [
            "high",
            "medium",
            "low",
            "unclassified"
        ]
    }

    return {
        "total_findings": len(findings),
        "findings_by_category": category_summary,
        "findings_by_severity": severity_summary,
        "overlap_group_count": len(overlap_groups),
        "findings_in_overlap_groups": sum(
            len(ids) for ids in overlap_groups.values()
        ),
        "overlap_groups": overlap_groups,
        "unique_affected_record_count": None,
        "unique_affected_record_note": (
            "Not calculated because individual findings can "
            "refer to overlapping records. Do not sum affected "
            "record counts to estimate unique affected records."
        )
    }


# ---------------------------------------------------------
# 7. ADVANCED QUALITY SUMMARY
# ---------------------------------------------------------

def preserve_advanced_quality_analysis(
    consolidated_report: dict
) -> dict:
    """
    Preserve categorical and IQR analysis separately.

    Statistical outliers are not automatically added to
    the 15 normalized consolidated findings.
    """

    advanced = consolidated_report.get(
        "advanced_quality_analysis",
        {}
    )

    categorical = advanced.get(
        "categorical_analysis",
        {}
    )

    statistical = advanced.get(
        "statistical_anomalies",
        {}
    )

    categorical_results = categorical.get("results", {})
    statistical_results = statistical.get("results", {})

    return {
        "categorical_analysis": {
            "columns_analysed": categorical.get(
                "columns_analysed", 0
            ),
            "columns_with_findings": categorical.get(
                "columns_with_findings", 0
            ),
            "results": categorical_results
        },
        "statistical_anomalies": {
            "columns_analysed": statistical.get(
                "columns_analysed", 0
            ),
            "columns_with_outlier_candidates": statistical.get(
                "columns_with_outlier_candidates", 0
            ),
            "results": statistical_results,
            "interpretation_note": (
                "Statistical outliers are investigation candidates "
                "and are not automatically confirmed data defects."
            )
        }
    }


# ---------------------------------------------------------
# 8. INPUT REPORT VALIDATION
# ---------------------------------------------------------

def load_consolidated_report() -> dict:
    """
    Load and validate the existing consolidated report.
    """

    if not INPUT_REPORT.exists():
        raise FileNotFoundError(
            f"Input report not found: {INPUT_REPORT}"
        )

    logger.info(
        "Loading consolidated report: %s",
        INPUT_REPORT.name
    )

    with INPUT_REPORT.open(
        "r",
        encoding="utf-8"
    ) as file:

        report = json.load(file)

    if not isinstance(report, dict):
        raise ValueError(
            "Consolidated report must contain a JSON object."
        )

    findings = report.get("findings")

    if not isinstance(findings, list):
        raise ValueError(
            "The consolidated report does not contain "
            "a valid findings list."
        )

    if not findings:
        raise ValueError(
            "No findings available for classification."
        )

    return report


# ---------------------------------------------------------
# 9. MAIN CLASSIFICATION ENGINE
# ---------------------------------------------------------

def run_finding_classifier() -> dict:
    """
    Execute the classification workflow and save the report.
    """

    logger.info(
        "Starting DataPulse Finding Classification..."
    )

    consolidated_report = load_consolidated_report()

    original_findings = consolidated_report["findings"]

    # Classify every existing consolidated finding.
    classified_findings = [
        classify_finding(finding, index)
        for index, finding in enumerate(
            original_findings,
            start=1
        )
    ]

    # Build classification summary.
    summary = build_summary(classified_findings)

    # Preserve advanced categorical and statistical analysis.
    advanced_summary = preserve_advanced_quality_analysis(
        consolidated_report
    )

    # Create final output report.
    classified_report = {
        "report_name": (
            "DataPulse Classified Quality Findings Report"
        ),
        "report_version": "1.0",
        "generated_at_utc": datetime.now(
            timezone.utc
        ).isoformat(),
        "phase": "Phase 2 - Milestone 5",

        "dataset": consolidated_report.get(
            "dataset",
            {}
        ),

        "analysis_method": {
            "approach": (
                "Rule-based classification of consolidated "
                "quality findings."
            ),
            "original_dataset_rescanned": False,
            "spark_jobs_rerun": False,
            "source_report": "consolidated_quality_report.json"
        },

        "classification_policy": {
            "severity_preserved": True,
            "original_affected_record_counts_preserved": True,
            "priority_rank_is_not_a_new_severity": True,
            "confirmed_defects_assumed": False,
            "overlapping_findings_identified": True
        },

        "summary": summary,

        "advanced_quality_analysis": advanced_summary,

        "findings": classified_findings,

        "quality_score": consolidated_report.get(
            "quality_score",
            {
                "overall": None,
                "status": "pending_evaluation"
            }
        ),

        "interpretation_notes": [
            "Classification does not confirm a data defect.",
            "Original finding severity and affected-record counts "
            "are preserved.",
            "Priority rank is an ordering aid and does not replace "
            "the original severity.",
            "Overlapping findings must not be summed as unique "
            "affected records.",
            "Statistical outlier candidates are preserved separately "
            "from normalized findings.",
            "Business rules must be verified before confirming "
            "potential data defects.",
            "No quality score has been invented."
        ],

        "analysis_status": "completed"
    }

    # -----------------------------------------------------
    # 10. SAVE REPORT SAFELY
    # -----------------------------------------------------

    OUTPUT_REPORT.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    temporary_output = OUTPUT_REPORT.with_suffix(
        ".json.tmp"
    )

    with temporary_output.open(
        "w",
        encoding="utf-8"
    ) as file:

        json.dump(
            classified_report,
            file,
            indent=4,
            ensure_ascii=False
        )

    # Replace output only after JSON has been written.
    temporary_output.replace(OUTPUT_REPORT)

    logger.info(
        "Finding classification completed successfully."
    )

    return classified_report


# ---------------------------------------------------------
# 11. PROGRAM ENTRY POINT
# ---------------------------------------------------------

if __name__ == "__main__":

    try:

        report = run_finding_classifier()

        summary = report["summary"]

        print("\n" + "=" * 48)
        print(" DATAPULSE - FINDING CLASSIFICATION")
        print("=" * 48)

        print(
            f"Dataset records: "
            f"{report['dataset'].get('total_records', 0):,}"
        )

        print(
            f"Total findings classified: "
            f"{summary['total_findings']}"
        )

        print("\nFindings by category:")

        for category, count in (
            summary["findings_by_category"].items()
        ):
            print(
                f"{category.replace('_', ' ').title()}: "
                f"{count}"
            )

        print("\nFindings by severity:")

        for severity, count in (
            summary["findings_by_severity"].items()
        ):
            print(
                f"{severity.title()}: {count}"
            )

        print(
            "\nOverlap groups detected: "
            f"{summary['overlap_group_count']}"
        )

        print("\nAdvanced quality analysis:")

        categorical = report[
            "advanced_quality_analysis"
        ]["categorical_analysis"]

        statistical = report[
            "advanced_quality_analysis"
        ]["statistical_anomalies"]

        print(
            "Categorical columns analysed: "
            f"{categorical['columns_analysed']}"
        )

        print(
            "Statistical columns analysed: "
            f"{statistical['columns_analysed']}"
        )

        print(
            "\nReport saved: "
            f"{OUTPUT_REPORT}"
        )

        print("=" * 48)

    except Exception as error:

        logger.exception(
            "Finding classification failed: %s",
            error
        )

        raise
