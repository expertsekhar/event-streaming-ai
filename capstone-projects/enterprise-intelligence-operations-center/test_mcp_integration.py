import pytest

from mcp_client import ALLOWED_TOOLS, select_tool_requests


def test_tool_selection_is_bounded_and_read_only():
    selected = select_tool_requests({
        "orderId": "order-1",
        "classification": "HIGH_VALUE",
        "requiresHumanApproval": True,
    })
    names = [item["name"] for item in selected]
    assert names == ["lookup_order", "get_operations_status", "search_policy"]
    assert set(names) <= ALLOWED_TOOLS
    assert all(item["name"] not in {"approve_order", "fulfill_order", "cancel_order"} for item in selected)


def test_missing_order_id_does_not_select_order_lookup():
    selected = select_tool_requests({
        "classification": "STANDARD",
        "requiresHumanApproval": False,
    })
    assert "lookup_order" not in [item["name"] for item in selected]


def test_allowlist_excludes_unapproved_tool():
    from mcp_client import _call_tools_async
    with pytest.raises(ValueError):
        import asyncio
        asyncio.run(_call_tools_async([{"name": "fulfill_order", "arguments": {"order_id": "order-1"}}]))
