"""Deterministic authorization boundary for agent/MCP tool requests.

This module is a teaching reference, not an identity provider. Callers MUST
supply principal claims obtained from a verified enterprise identity token by
trusted middleware. Never construct claims from model output or event fields.
"""
from __future__ import annotations
from dataclasses import dataclass
from typing import Any

MAX_ARGUMENT_BYTES = 4096
MAX_STRING_LENGTH = 512

class ToolPolicyError(PermissionError):
    """A tool request failed a deterministic security policy."""

@dataclass(frozen=True)
class VerifiedPrincipal:
    subject: str
    roles: frozenset[str]
    scopes: frozenset[str]
    authenticated: bool
    # Set only by trusted auth middleware after token signature/issuer/audience checks.
    issuer: str

READ_ONLY_TOOLS = {
    "get_order_status": {"scope": "orders:read", "required": {"order_id"}, "optional": set()},
    "get_operations_status": {"scope": "operations:read", "required": set(), "optional": {"site_id"}},
    "search_policy": {"scope": "policies:read", "required": {"query"}, "optional": {"classification"}},
}
FORBIDDEN_ARGUMENT_KEYS = {
    "command", "shell", "script", "sql", "query_raw", "url", "callback_url",
    "authorization", "access_token", "password", "secret", "api_key",
}

def _validate_value(value: Any, key: str) -> None:
    if key.lower() in FORBIDDEN_ARGUMENT_KEYS:
        raise ToolPolicyError(f"Argument '{key}' is not accepted by the tool gateway")
    if isinstance(value, str):
        if len(value) > MAX_STRING_LENGTH:
            raise ToolPolicyError("String argument exceeds the configured limit")
        if "\x00" in value:
            raise ToolPolicyError("NUL bytes are not accepted")
    elif isinstance(value, (int, float, bool)) or value is None:
        return
    else:
        raise ToolPolicyError("Nested objects and arrays are not accepted by this gateway")

def authorize_tool_call(
    principal: VerifiedPrincipal,
    tool_name: str,
    arguments: dict[str, Any],
    *,
    requested_by_model: bool = True,
) -> dict[str, Any]:
    """Return a normalized allow decision or raise; never executes the tool."""
    if not isinstance(principal, VerifiedPrincipal) or not principal.authenticated:
        raise ToolPolicyError("An authenticated principal is required")
    if not principal.subject.strip() or not principal.issuer.startswith("https://"):
        raise ToolPolicyError("Principal must come from a trusted HTTPS issuer")
    if not isinstance(arguments, dict):
        raise ToolPolicyError("Tool arguments must be an object")
    if tool_name not in READ_ONLY_TOOLS:
        raise ToolPolicyError("Tool is not in the server-side read-only allowlist")
    rule = READ_ONLY_TOOLS[tool_name]
    keys = set(arguments)
    if not rule["required"].issubset(keys) or not keys.issubset(rule["required"] | rule["optional"]):
        raise ToolPolicyError("Tool argument names do not match the declared contract")
    if len(str(arguments).encode("utf-8")) > MAX_ARGUMENT_BYTES:
        raise ToolPolicyError("Tool argument payload exceeds the configured limit")
    for key, value in arguments.items():
        _validate_value(value, key)
    required_scope = rule["scope"]
    if required_scope not in principal.scopes:
        raise ToolPolicyError("Principal lacks the required tool scope")
    # Model-originated requests never confer privilege. The authenticated
    # principal's scope is the authority; this function has no write tools.
    return {
        "decision": "ALLOW_READ_ONLY",
        "principal": principal.subject,
        "tool": tool_name,
        "scope": required_scope,
        "modelRequested": bool(requested_by_model),
        "sideEffect": False,
    }
