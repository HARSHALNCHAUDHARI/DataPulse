"""
DataPulse Rule Audit
Creates a traceable audit register from the actual Phase 1/2 reports.
No source data is modified and no candidate is promoted to confirmed defect.
"""
import json
from pathlib import Path
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[1]
REPORTS = ROOT / "reports"
OUTPUT = REPORTS / "rule_audit_report.json"

def read_json(name):
    path = REPORTS / name
    if not path.exists():
        raise FileNotFoundError(f"Missing required report: {path}")
    return json.loads(path.read_text(encoding="utf-8-sig"))

def main():
    phase1 = read_json("data_quality_report.json")
    phase2 = read_json("advanced_consistency_report.json")
    classified = read_json("classified_quality_report.json")
    composite = read_json("composite_key_analysis_report.json")
    advanced = read_json("advanced_quality_report.json")

    entries = []
    for finding in phase1.get("findings", []):
        issue = finding.get("issue", "")
        if "Missing values" in issue:
            decision = "Keep as measured completeness finding; determine whether nulls are permitted by source semantics."
            confidence = "measurement_confirmed_semantics_pending"
        elif "Negative passenger fare" in issue or "Negative driver payment" in issue:
            decision = "Retain as candidate; refunds, adjustments or corrections may explain negative monetary values."
            confidence = "business_rule_validation_required"
        elif "Zero trip distance" in issue or "Zero trip duration" in issue:
            decision = "Retain as candidate; verify legitimate edge cases and source recording behaviour."
            confidence = "business_rule_validation_required"
        elif "Trip duration exceeds" in issue:
            decision = "Retain as candidate; long trips may be legitimate. Do not classify solely by threshold."
            confidence = "threshold_review_required"
        elif "Pickup before request" in issue or "Pickup before on-scene" in issue:
            decision = "Review timestamp definitions, timezone and event semantics before treating as a violation."
            confidence = "timestamp_semantics_required"
        elif "Duration mismatch" in issue:
            decision = "Retain as candidate; verify trip_time units and timestamp-derived duration. Overlaps another duration rule."
            confidence = "measurement_definition_review_required"
        else:
            decision = "Retain as investigation candidate until business meaning is verified."
            confidence = "review_required"
        entries.append({
            "source_report": "data_quality_report.json",
            "category": finding.get("category"),
            "issue": issue,
            "columns": [finding["column"]] if finding.get("column") else [],
            "affected_records": finding.get("affected_records"),
            "affected_percentage": finding.get("affected_percentage"),
            "current_status": finding.get("status", "requires_investigation"),
            "audit_decision": decision,
            "audit_status": confidence
        })

    # Add Phase 2 consistency checks not already represented in Phase 1.
    phase1_names = {f.get("issue") for f in phase1.get("findings", [])}
    for finding in phase2.get("findings", []):
        if finding.get("issue") in phase1_names:
            continue
        issue = finding.get("issue", "")
        if "WAV match without WAV request" in issue:
            decision = "Do not mark invalid until TLC WAV request/match field semantics and allowed combinations are verified."
        else:
            decision = "Retain as candidate; verify the documented business rule and source semantics."
        entries.append({
            "source_report": "advanced_consistency_report.json",
            "category": finding.get("category"),
            "issue": issue,
            "columns": finding.get("columns", []),
            "affected_records": finding.get("affected_records"),
            "affected_percentage": finding.get("affected_percentage"),
            "current_status": finding.get("status", "requires_investigation"),
            "audit_decision": decision,
            "audit_status": "business_rule_validation_required"
        })

    overlap = classified.get("summary", {}).get("overlap_groups", {})
    output = {
        "report_name": "DataPulse Accuracy and Rule Audit",
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "dataset": phase1.get("dataset", {}),
        "audit_summary": {
            "rules_reviewed": len(entries),
            "confirmed_defects": 0,
            "investigation_candidates": len(entries),
            "overlap_groups_from_classification": overlap,
            "composite_key_duplicate_groups": composite["composite_key_analysis"]["duplicate_key_groups"],
            "categorical_flag_columns_checked": advanced["categorical_integrity"]["columns_analysed"],
            "categorical_flag_columns_with_findings": advanced["categorical_integrity"]["columns_with_findings"]
        },
        "audit_policy": [
            "A rule hit is not automatically a confirmed data defect.",
            "Do not sum affected-record counts across overlapping rules.",
            "Validate field definitions, business semantics and timestamp conventions before changing rule status.",
            "Preserve raw data; any cleaning must write to a separate output."
        ],
        "findings": entries,
        "analysis_status": "completed_initial_documentary_audit"
    }
    OUTPUT.write_text(json.dumps(output, indent=4), encoding="utf-8")
    print("DATAPULSE RULE AUDIT COMPLETED")
    print(f"Rules reviewed: {len(entries)}")
    print("Confirmed defects: 0 (none established by current evidence)")
    print(f"Report saved: {OUTPUT}")

if __name__ == "__main__":
    main()
