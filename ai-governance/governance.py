"""Dependency-free AI asset governance, release gate and telemetry helpers."""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any

RISK_RANK = {"LOW": 1, "MEDIUM": 2, "HIGH": 3, "CRITICAL": 4}
REQUIRED_APPROVALS = {
    "LOW": {"service_owner"},
    "MEDIUM": {"service_owner", "domain_owner"},
    "HIGH": {"service_owner", "domain_owner", "risk_owner", "security_owner"},
    "CRITICAL": {"service_owner", "domain_owner", "risk_owner", "security_owner", "executive_risk_committee"},
}


class GovernanceError(ValueError):
    pass


@dataclass(frozen=True)
class Asset:
    asset_id: str
    version: str
    risk_tier: str
    owner: str
    immutable_version: bool = True


def validate_asset(asset: Asset) -> None:
    if not all(isinstance(v, str) and v.strip() for v in (asset.asset_id, asset.version, asset.owner)):
        raise GovernanceError("asset id, version and owner are required")
    if asset.risk_tier not in RISK_RANK:
        raise GovernanceError("unknown risk tier")
    if not asset.immutable_version:
        raise GovernanceError("release must reference an immutable version")


def release_decision(
    asset: Asset,
    evaluation: dict[str, Any],
    approvals: dict[str, str],
    evidence_refs: list[str],
    rollback_target: str | None,
    actor: str,
) -> dict[str, Any]:
    """Return a decision; this helper does not deploy or change any alias."""
    validate_asset(asset)
    if not evaluation.get("passed") or float(evaluation.get("pass_rate", 0)) < 0.95:
        raise GovernanceError("evaluation gate failed: require passed=true and pass_rate >= 0.95")
    required = REQUIRED_APPROVALS[asset.risk_tier]
    missing = required - set(approvals)
    if missing:
        raise GovernanceError(f"missing approvals: {', '.join(sorted(missing))}")
    if any(not value.strip() for value in approvals.values()):
        raise GovernanceError("approval references must be non-empty")
    if any(approver == actor for approver in approvals.values()):
        raise GovernanceError("self-approval is prohibited")
    if len(set(approvals.values())) != len(approvals):
        raise GovernanceError("approvals must be from distinct approvers")
    if not evidence_refs or any(not item.strip() for item in evidence_refs):
        raise GovernanceError("evidence references are required")
    if not rollback_target or rollback_target == asset.version:
        raise GovernanceError("a distinct rollback target is required")
    return {
        "decision": "ELIGIBLE_FOR_STAGING",
        "asset_id": asset.asset_id,
        "version": asset.version,
        "risk_tier": asset.risk_tier,
        "approval_roles": sorted(required),
        "evidence_refs": list(evidence_refs),
        "rollback_target": rollback_target,
    }


def estimate_usage_cost(input_tokens: int, output_tokens: int, input_rate_per_million: float, output_rate_per_million: float) -> float:
    """Estimate cost using caller-supplied rates; not a live provider price lookup."""
    values = (input_tokens, output_tokens, input_rate_per_million, output_rate_per_million)
    if any(value < 0 for value in values):
        raise GovernanceError("token counts and rates must be non-negative")
    return (input_tokens * input_rate_per_million + output_tokens * output_rate_per_million) / 1_000_000


def summarise_telemetry(records: list[dict[str, Any]]) -> dict[str, Any]:
    """Aggregate bounded numeric telemetry; caller must pre-redact content and IDs."""
    if not records:
        return {"count": 0, "avg_latency_ms": 0.0, "total_tokens": 0, "policy_violations": 0}
    latencies = [float(row["latency_ms"]) for row in records]
    tokens = [int(row["total_tokens"]) for row in records]
    violations = [int(row.get("policy_violation", 0)) for row in records]
    if any(x < 0 for x in latencies + tokens + violations):
        raise GovernanceError("telemetry values must be non-negative")
    return {
        "count": len(records),
        "avg_latency_ms": sum(latencies) / len(latencies),
        "total_tokens": sum(tokens),
        "policy_violations": sum(violations),
    }
