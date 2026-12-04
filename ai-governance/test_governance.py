import pytest

from governance import Asset, GovernanceError, estimate_usage_cost, release_decision, summarise_telemetry


def high_asset():
    return Asset("order-risk-assistant", "1.2.0", "HIGH", "platform-team")


def approvals():
    return {"service_owner": "alice", "domain_owner": "bob", "risk_owner": "carol", "security_owner": "dave"}


def test_high_risk_release_requires_evaluation_approvals_evidence_and_rollback():
    result = release_decision(high_asset(), {"passed": True, "pass_rate": 0.98}, approvals(),
                              ["eval-run-42", "security-review-7"], "1.1.0", "release-bot")
    assert result["decision"] == "ELIGIBLE_FOR_STAGING"


def test_failed_evaluation_blocks_release():
    with pytest.raises(GovernanceError, match="evaluation gate"):
        release_decision(high_asset(), {"passed": False, "pass_rate": 1.0}, approvals(),
                         ["eval"], "1.1.0", "release-bot")


def test_missing_approval_blocks_release():
    with pytest.raises(GovernanceError, match="missing approvals"):
        release_decision(high_asset(), {"passed": True, "pass_rate": 1.0}, {}, ["eval"], "1.1.0", "bot")


def test_self_approval_and_duplicate_approver_are_rejected():
    self_approvals = approvals()
    self_approvals["risk_owner"] = "release-bot"
    with pytest.raises(GovernanceError, match="self-approval"):
        release_decision(high_asset(), {"passed": True, "pass_rate": 1.0}, self_approvals, ["eval"], "1.1.0", "release-bot")
    duplicate = {"service_owner":"same","domain_owner":"same","risk_owner":"risk","security_owner":"security"}
    with pytest.raises(GovernanceError, match="distinct"):
        release_decision(high_asset(), {"passed": True, "pass_rate": 1.0}, duplicate, ["eval"], "1.1.0", "bot")


def test_cost_estimate_uses_explicit_rates():
    assert estimate_usage_cost(1_000_000, 500_000, 2.0, 4.0) == 4.0


def test_telemetry_summary():
    result = summarise_telemetry([{"latency_ms":100,"total_tokens":200,"policy_violation":0},
                                  {"latency_ms":300,"total_tokens":400,"policy_violation":1}])
    assert result["avg_latency_ms"] == 200
    assert result["total_tokens"] == 600
    assert result["policy_violations"] == 1
