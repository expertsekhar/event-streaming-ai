import pytest

from privacy_engineering import (
    AssetMetadata, GovernanceError, may_flow, pseudonymous_reference,
    redact_text, validate_ai_context,
)


def test_asset_metadata_requires_valid_classification():
    AssetMetadata("orders", "ops", "fulfilment", "CONFIDENTIAL", True, "r1", "1").validate()
    with pytest.raises(GovernanceError):
        AssetMetadata("orders", "ops", "fulfilment", "SECRET", True, "r1", "1").validate()


def test_classification_flow_blocks_down_classification():
    assert may_flow("CONFIDENTIAL", "RESTRICTED")
    assert not may_flow("RESTRICTED", "INTERNAL")
    with pytest.raises(GovernanceError):
        may_flow("UNKNOWN", "INTERNAL")


def test_redaction_masks_common_demo_patterns():
    result = redact_text("Contact a.person@example.com or +919876543210; api_key=abc123")
    assert "a.person@example.com" not in result
    assert "+919876543210" not in result
    assert "abc123" not in result


def test_pseudonymous_reference_is_keyed_and_stable():
    key = b"x" * 32
    assert pseudonymous_reference("customer-123", key) == pseudonymous_reference("customer-123", key)
    assert pseudonymous_reference("customer-123", key) != pseudonymous_reference("customer-123", b"y" * 32)
    with pytest.raises(GovernanceError):
        pseudonymous_reference("customer-123", b"short")


def test_ai_context_is_allowlisted():
    assert validate_ai_context({"order_status": "OPEN"}, {"order_status"}) == {"order_status": "OPEN"}
    with pytest.raises(GovernanceError):
        validate_ai_context({"email": "person@example.com"}, {"order_status"})
