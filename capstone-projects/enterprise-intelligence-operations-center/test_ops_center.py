import pytest

from ops_center import orchestrate


def intelligence(classification="STANDARD", approval=False):
    return {
        "specversion": "1.0",
        "id": "intel-1",
        "type": "com.example.order.intelligence.v1",
        "data": {
            "sourceEventId": "event-1",
            "orderId": "order-1",
            "customerId": "customer-1",
            "classification": classification,
            "signals": ["amount_threshold"] if classification == "HIGH_VALUE" else [],
            "requiresHumanApproval": approval,
        },
    }


def test_standard_case_routes_to_standard_queue():
    case = orchestrate(intelligence())
    assert case["data"]["operations"]["queue"] == "standard-processing"
    assert case["data"]["approvalRequired"] is False
    assert case["data"]["actionExecuted"] is False


def test_high_value_case_requires_human_review():
    case = orchestrate(intelligence("HIGH_VALUE", True))
    assert case["data"]["operations"]["queue"] == "human-review"
    assert case["data"]["status"] == "PENDING_HUMAN_REVIEW"
    assert case["data"]["actionExecuted"] is False


def test_approval_flag_cannot_be_omitted():
    payload = intelligence()
    del payload["data"]["requiresHumanApproval"]
    with pytest.raises(ValueError):
        orchestrate(payload)


def test_unknown_classification_is_rejected():
    with pytest.raises(ValueError):
        orchestrate(intelligence("UNKNOWN"))
