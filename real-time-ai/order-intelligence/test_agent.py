from decimal import Decimal

import pytest

from agent import classify_order


def event(amount="1250.00"):
    return {
        "specversion": "1.0",
        "id": "evt-123",
        "source": "urn:example:orders",
        "type": "com.example.order.created.v1",
        "time": "2026-01-01T00:00:00+00:00",
        "data": {
            "orderId": "ORD-1",
            "customerId": "CUST-1",
            "amount": amount,
            "currency": "INR",
        },
    }


def test_standard_order_is_recommended_for_standard_workflow():
    result = classify_order(event(), Decimal("10000"))
    assert result["data"]["classification"] == "STANDARD"
    assert result["data"]["requiresHumanApproval"] is False
    assert result["data"]["actionExecuted"] is False


def test_high_value_order_requires_human_approval():
    result = classify_order(event("15000"), Decimal("10000"))
    assert result["data"]["classification"] == "HIGH_VALUE"
    assert result["data"]["requiresHumanApproval"] is True
    assert result["data"]["actionExecuted"] is False


@pytest.mark.parametrize("amount", ["0", "-10", "NaN", "Infinity", "not-money"])
def test_invalid_amount_is_rejected(amount):
    with pytest.raises(ValueError):
        classify_order(event(amount), Decimal("10000"))


def test_missing_customer_is_rejected():
    payload = event()
    payload["data"]["customerId"] = ""
    with pytest.raises(ValueError):
        classify_order(payload, Decimal("10000"))
