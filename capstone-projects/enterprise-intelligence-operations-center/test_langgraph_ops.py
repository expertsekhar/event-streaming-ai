import pytest

from langgraph_ops import build_graph, process_event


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


@pytest.fixture
def graph():
    return build_graph()


def test_standard_event_routes_to_standard_queue(graph):
    case = process_event(graph, intelligence())
    assert case["data"]["operations"]["queue"] == "standard-processing"
    assert case["data"]["status"] == "RECOMMENDED"
    assert case["data"]["actionExecuted"] is False
    assert case["data"]["policyEvidence"]
    assert case["data"]["risk"]["policyEvidenceFound"] is True
    assert {item["tool"] for item in case["data"]["mcpToolResults"]} == {
        "lookup_order", "get_operations_status", "search_policy"
    }


def test_high_value_event_routes_to_human_review(graph):
    case = process_event(graph, intelligence("HIGH_VALUE", True))
    assert case["data"]["operations"]["queue"] == "human-review"
    assert case["data"]["status"] == "PENDING_HUMAN_REVIEW"
    assert case["data"]["approvalRequired"] is True
    assert case["data"]["actionExecuted"] is False


def test_invalid_classification_fails_validation(graph):
    with pytest.raises(ValueError):
        process_event(graph, intelligence("UNRECOGNIZED"))


def test_missing_approval_flag_fails_validation(graph):
    event = intelligence()
    del event["data"]["requiresHumanApproval"]
    with pytest.raises(ValueError):
        process_event(graph, event)
