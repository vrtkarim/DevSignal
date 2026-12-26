"""Deterministic checks on captured evidence. No external actions are taken."""
from datetime import datetime
from statistics import median


def publication_mix(alert):
    counts = {name: alert["by_kind"].get(name, 0) for name in ("release", "model", "dataset")}
    return {**counts, "share": round(sum(counts.values()) / alert["events"], 3)}


def repository_mix(alert):
    issues = alert["by_kind"].get("issue", 0)
    pulls = alert["by_kind"].get("pull_request", 0)
    return {"issues": issues, "pull_requests": pulls, "issue_share": round(issues / (issues + pulls), 3)}


def critique(evidence, analysis):
    alert = evidence["detected_event"]
    start = datetime.fromisoformat(alert["window_start"])
    end = datetime.fromisoformat(alert["window_end"])
    references = {ref["event_id"]: ref for ref in alert.get("evidence", [])}
    verified = set()
    providers = set()
    for record in evidence["supporting_records"]:
        ref = references.get(record["event_id"])
        if not ref or record["source"] != ref["source"] or record["topic"] != ref.get("topic", alert["topic"]):
            continue
        if not start <= datetime.fromisoformat(record["event_time"]) < end:
            continue
        if ref.get("kind") and record.get("payload", {}).get("kind", ref["kind"]) != ref["kind"]:
            continue
        verified.add(record["event_id"])
        providers.add(record["source"])

    failures = []
    counts = {k: v for k, v in alert["by_source"].items() if v > 0}
    if len(providers) < 2 or set(counts) != providers or len(verified) != len(references):
        failures.append("incomplete_cross_source_evidence")
    if sum(counts.values()) != alert["events"] or len(counts) != alert["sources"]:
        failures.append("inconsistent_counts")
    if max(counts.values(), default=0) > 0.9 * alert["events"]:
        failures.append("one_source_over_90_percent")
    forecast = analysis["forecast"]
    if forecast["status"] != "ready":
        failures.append("forecast_unavailable")
    elif forecast["model_mae"] >= forecast["baseline_mae"]:
        failures.append("forecast_does_not_beat_baseline")
    prior = [row["events"] for row in evidence["recent_activity"]
             if datetime.fromisoformat(row["window_start"]) < start]
    # Missing windows may reflect an outage. Compare only against recorded activity.
    typical = median(prior) if len(prior) >= 10 else None
    if alert.get("event_type") == "release_followup":
        # The two linked records do not measure the total volume of this hour.
        failures.append("release_impact_unverified")
    elif typical is None:
        failures.append("sparse_recent_history")
    elif alert["events"] < 2 * typical:
        failures.append("below_twice_recent_median")
    return {
        "agent": "critic", "event_id": alert["event_id"], "topic": alert["topic"],
        "verified_sources": sorted(providers), "verified_evidence": len(verified),
        "prior_windows": len(prior), "median_active_window": typical, "flags": failures,
    }


def decide(evidence, analysis, checks):
    alert = evidence["detected_event"]
    primary, count = max(alert["by_source"].items(), key=lambda pair: pair[1])
    # An ordinal policy score, not a calibrated probability of an incident.
    flags = checks["flags"]
    confidence = 0.9 if not flags else 0.5
    if "incomplete_cross_source_evidence" in flags or "inconsistent_counts" in flags:
        confidence = 0.2
    tools = evidence.get("tools", []) + [key for key in analysis if key not in ("event_id", "agent", "topic")]
    if alert.get("event_type") == "release_followup":
        signal = alert["evidence"][1]
        explanation = (f"A {signal['source']} {signal['kind']} matched {alert['project']} "
                       f"{alert['delay_seconds']} seconds after its PyPI release. "
                       "Check the affected version before attributing the report to this release.")
    else:
        explanation = (f"The {alert['topic']} window recorded {alert['events']} events across "
                       f"{alert['sources']} sources. {primary} contributed {count}. "
                       "Timing alone does not establish a shared cause.")
    return {
        "agent": "decision", "event_id": alert["event_id"], "topic": alert["topic"],
        "detected_event": alert, "evidence": evidence["supporting_records"],
        "tools": tools, "analysis": analysis, "critique": checks, "confidence": confidence,
        "explanation": explanation,
        "recommended_action": "human_review" if confidence < 0.8 else "monitor_next_hour",
    }
