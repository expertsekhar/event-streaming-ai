"""Small event contract used by the Kafka producer and consumer."""

from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
from uuid import uuid4
import json


def create_order_created_event(
    order_id: str,
    customer_id: str,
    amount: str,
    currency: str = "INR",
) -> dict:
    """Create a JSON-serializable OrderCreated event.

    The example uses strings for monetary amounts to avoid binary floating-point
    representation errors in a learning event contract.
    """
    if not order_id.strip():
        raise ValueError("order_id must not be empty")
    if not customer_id.strip():
        raise ValueError("customer_id must not be empty")

    value = Decimal(amount)
    if value <= 0:
        raise ValueError("amount must be greater than zero")

    return {
        "specversion": "1.0",
        "id": str(uuid4()),
        "source": "urn:example:orders",
        "type": "com.example.order.created.v1",
        "time": datetime.now(timezone.utc).isoformat(),
        "datacontenttype": "application/json",
        "data": {
            "orderId": order_id,
            "customerId": customer_id,
            "amount": format(value, "f"),
            "currency": currency,
        },
    }


def serialize_event(event: dict) -> bytes:
    """Serialize an event to UTF-8 JSON bytes."""
    return json.dumps(event, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
