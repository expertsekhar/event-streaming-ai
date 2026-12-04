"""Small stdio MCP client used by the LangGraph tool-selection node."""
from __future__ import annotations

import asyncio
import json
import os
import sys
from pathlib import Path
from typing import Any

from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client

SERVER = Path(__file__).with_name("mcp_server.py")
ALLOWED_TOOLS = {"lookup_order", "get_operations_status", "search_policy"}


def select_tool_requests(data: dict[str, Any]) -> list[dict[str, Any]]:
    """Select only allowlisted, read-only tools using validated event fields."""
    requests: list[dict[str, Any]] = []
    order_id = data.get("orderId")
    if isinstance(order_id, str) and order_id:
        requests.append({"name": "lookup_order", "arguments": {"order_id": order_id}})
    requests.append({"name": "get_operations_status", "arguments": {}})
    query = (
        f"Order classification {data.get('classification', '')}; "
        f"approval required {data.get('requiresHumanApproval', False)}; "
        "order approval, human review, operational escalation, audit evidence"
    )
    requests.append({"name": "search_policy", "arguments": {"query": query, "top_k": 3}})
    return requests


async def _call_tools_async(requests: list[dict[str, Any]]) -> list[dict[str, Any]]:
    unknown = {item.get("name") for item in requests} - ALLOWED_TOOLS
    if unknown:
        raise ValueError(f"tool is not allowlisted: {sorted(unknown)}")
    params = StdioServerParameters(
        command=sys.executable,
        args=[str(SERVER)],
        env={**os.environ, "POLICY_CLEARANCE": "INTERNAL"},
    )
    results: list[dict[str, Any]] = []
    async with stdio_client(params) as (read_stream, write_stream):
        async with ClientSession(read_stream, write_stream) as session:
            await session.initialize()
            for item in requests:
                result = await session.call_tool(item["name"], item["arguments"])
                if getattr(result, "isError", False):
                    raise RuntimeError(f"MCP tool failed: {item['name']}")
                text_blocks = [part.text for part in result.content if hasattr(part, "text")]
                if not text_blocks:
                    raise RuntimeError(f"MCP tool returned no text result: {item['name']}")
                try:
                    payload = json.loads(text_blocks[0])
                except json.JSONDecodeError:
                    payload = {"result": text_blocks[0]}
                results.append({"tool": item["name"], "result": payload})
    return results


def call_tools(requests: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Synchronous bridge for the synchronous LangGraph node."""
    return asyncio.run(_call_tools_async(requests))
