import pytest
import langgraph_ops
from langgraph.checkpoint.sqlite import SqliteSaver
from langgraph_ops import build_graph, resume_event, start_event, thread_config

def intelligence(classification="STANDARD",approval=False):
    return {"specversion":"1.0","id":"intel-1","type":"com.example.order.intelligence.v1","data":{"sourceEventId":"event-1","orderId":"order-1","customerId":"customer-1","classification":classification,"signals":["amount_threshold"] if classification=="HIGH_VALUE" else [],"requiresHumanApproval":approval}}

@pytest.fixture
def graph(tmp_path,monkeypatch):
    monkeypatch.setattr(langgraph_ops,"call_tools",lambda _requests:[{"tool":"lookup_order","result":{"found":True}}])
    with SqliteSaver.from_conn_string(str(tmp_path/"checkpoints.sqlite3")) as saver:
        yield build_graph(checkpointer=saver)

def test_standard_event_completes_without_interrupt(graph):
    result=start_event(graph,intelligence()); case=result["case"]
    assert case["data"]["operations"]["queue"]=="standard-processing"
    assert case["data"]["status"]=="RECOMMENDED"
    assert case["data"]["actionExecuted"] is False

def test_high_value_event_pauses_and_resumes(graph):
    pending=start_event(graph,intelligence("HIGH_VALUE",True))
    assert "__interrupt__" in pending
    assert pending["__interrupt__"][0].value["caseId"]=="CASE-event-1"
    assert graph.get_state(thread_config("CASE-event-1")).next==("human_review",)
    approval={"type":"com.example.enterprise.ops.approval.decision.v1","data":{"caseId":"CASE-event-1","decision":"APPROVED","actorId":"alex.approver","actorRole":"OPS_APPROVER","reason":"Reviewed evidence","actionExecuted":False}}
    case=resume_event(graph,approval)
    assert case["data"]["status"]=="APPROVED_FOR_NEXT_STAGE"
    assert case["data"]["operations"]["queue"]=="approved-next-stage"
    assert case["data"]["actionExecuted"] is False

def test_rejected_approval_closes_case_without_action(graph):
    start_event(graph,intelligence("HIGH_VALUE",True))
    approval={"type":"com.example.enterprise.ops.approval.decision.v1","data":{"caseId":"CASE-event-1","decision":"REJECTED","actorId":"alex.approver","actorRole":"OPS_APPROVER","reason":"Insufficient evidence","actionExecuted":False}}
    case=resume_event(graph,approval)
    assert case["data"]["status"]=="REJECTED"
    assert case["data"]["actionExecuted"] is False

def test_resume_rejects_wrong_case_id(graph):
    start_event(graph,intelligence("HIGH_VALUE",True))
    with pytest.raises(ValueError,match="no interrupted workflow"):
        resume_event(graph,{"data":{"caseId":"CASE-other","decision":"APPROVED"}})
