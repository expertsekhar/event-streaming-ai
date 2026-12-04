"""Read-only MCP server exposing bounded enterprise demo tools.

Run over stdio for local MCP clients. All records are synthetic fixtures.
No write, approval, payment, fulfillment, or mutation tools are exposed.
"""
from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

from mcp.server.fastmcp import FastMCP
from policy_rag import PolicyRetriever

mcp = FastMCP("event-streaming-ai-enterprise-readonly")

ORDERS = {
    "order-1": {"orderId": "order-1", "customerId": "customer-1", "status": "PENDING_REVIEW", "amount": "12500.00", "currency": "INR"},
    "order-2": {"orderId": "order-2", "customerId": "customer-2", "status": "PROCESSING", "amount": "2400.00", "currency": "INR"},
}
CUSTOMERS = {
    "customer-1": {"customerId": "customer-1", "segment": "BUSINESS", "region": "WEST"},
    "customer-2": {"customerId": "customer-2", "segment": "RETAIL", "region": "EAST"},
}


def _valid_identifier(value: str, label: str) -> str:
    if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", value):
        raise ValueError(f"{label} must be a 1-64 character identifier")
    return value


@mcp.tool()
def lookup_order(order_id: str) -> dict[str, Any]:
    """Read a synthetic order record by its exact order identifier."""
    order_id = _valid_identifier(order_id, "order_id")
    record = ORDERS.get(order_id)
    return {"found": bool(record), "record": record}


@mcp.tool()
def lookup_customer(customer_id: str) -> dict[str, Any]:
    """Read a minimal synthetic customer profile by exact identifier."""
    customer_id = _valid_identifier(customer_id, "customer_id")
    record = CUSTOMERS.get(customer_id)
    return {"found": bool(record), "record": record}


@mcp.tool()
def get_operations_status() -> dict[str, Any]:
    """Return static demo status for the local operations environment."""
    return {
        "environment": "DEMO",
        "service": "enterprise-operations-center",
        "status": "AVAILABLE",
        "actionExecutionEnabled": False,
    }


@mcp.tool()
def search_policy(query: str, top_k: int = 3) -> dict[str, Any]:
    """Search the local, clearance-filtered sample policy corpus."""
    if not isinstance(query, str) or not query.strip() or len(query) > 1000:
        raise ValueError("query must contain 1-1000 characters")
    if not isinstance(top_k, int) or not 1 <= top_k <= 5:
        raise ValueError("top_k must be between 1 and 5")
    retriever = PolicyRetriever(clearance="INTERNAL")
    return {"results": retriever.search(query, top_k=top_k)}


if __name__ == "__main__":
    mcp.run(transport="stdio")
