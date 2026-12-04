import json

import pytest

from event_app.events import create_order_created_event, serialize_event


def test_order_event_has_expected_envelope_and_payload():
    event = create_order_created_event("ORD-1", "CUST-1", "1499.00")
    assert event["type"] == "com.example.order.created.v1"
    assert event["source"] == "urn:example:orders"
    assert event["data"]["amount"] == "1499.00"
    assert event["data"]["currency"] == "INR"
    assert event["id"]


def test_serialization_produces_json_bytes():
    event = create_order_created_event("ORD-2", "CUST-2", "99.50")
    decoded = json.loads(serialize_event(event).decode("utf-8"))
    assert decoded["data"]["orderId"] == "ORD-2"


@pytest.mark.parametrize(
    "order_id,customer_id,amount",
    [
        ("", "CUST-1", "10.00"),
        ("ORD-1", "", "10.00"),
        ("ORD-1", "CUST-1", "0"),
        ("ORD-1", "CUST-1", "-1"),
    ],
)
def test_invalid_order_event_is_rejected(order_id, customer_id, amount):
    with pytest.raises(ValueError):
        create_order_created_event(order_id, customer_id, amount)
