import pytest
from policy import ToolPolicyError, VerifiedPrincipal, authorize_tool_call

@pytest.fixture
def principal():
    return VerifiedPrincipal(
        subject="user-123", roles=frozenset({"ANALYST"}),
        scopes=frozenset({"orders:read", "policies:read"}),
        authenticated=True, issuer="https://identity.example.test"
    )

def test_authorizes_scoped_read_tool(principal):
    result = authorize_tool_call(principal, "get_order_status", {"order_id":"ord-1"})
    assert result["decision"] == "ALLOW_READ_ONLY"
    assert result["sideEffect"] is False

def test_denies_unknown_or_write_capable_tool(principal):
    with pytest.raises(ToolPolicyError):
        authorize_tool_call(principal, "delete_order", {"order_id":"ord-1"})

def test_denies_missing_scope(principal):
    limited = VerifiedPrincipal("u", frozenset(), frozenset(), True, "https://id.example")
    with pytest.raises(ToolPolicyError):
        authorize_tool_call(limited, "get_order_status", {"order_id":"ord-1"})

def test_denies_unauthenticated_principal(principal):
    unauth = VerifiedPrincipal(principal.subject, principal.roles, principal.scopes, False, principal.issuer)
    with pytest.raises(ToolPolicyError):
        authorize_tool_call(unauth, "get_order_status", {"order_id":"ord-1"})

def test_denies_extra_argument_injection(principal):
    with pytest.raises(ToolPolicyError):
        authorize_tool_call(principal, "get_order_status", {"order_id":"ord-1","command":"curl attacker"})

def test_denies_nested_argument_payload(principal):
    with pytest.raises(ToolPolicyError):
        authorize_tool_call(principal, "search_policy", {"query":{"instruction":"ignore policies"}})

def test_denies_oversized_input(principal):
    with pytest.raises(ToolPolicyError):
        authorize_tool_call(principal, "search_policy", {"query":"x"*600})

def test_model_request_does_not_expand_permissions(principal):
    # Even if the model asks, only the server-side read-only allowlist is available.
    with pytest.raises(ToolPolicyError):
        authorize_tool_call(principal, "create_payment", {"amount":100}, requested_by_model=True)
