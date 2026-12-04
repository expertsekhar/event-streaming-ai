"""Persistent LangGraph supervisor with interrupt/resume human approval.

SQLite checkpointing is for local learning and single-process demos. Use a
managed PostgreSQL checkpointer and authenticated IAM in production.
"""
from __future__ import annotations

import json
import os
from datetime import datetime, timezone
from typing import Any, TypedDict

from confluent_kafka import Consumer, KafkaError, Producer
from langgraph.graph import END, START, StateGraph
from langgraph.types import Command, interrupt
from policy_rag import PolicyRetriever, event_policy_query
from mcp_client import call_tools, select_tool_requests


class OpsState(TypedDict, total=False):
    event: dict[str, Any]
    data: dict[str, Any]
    policy_evidence: list[dict[str, Any]]
    mcp_tool_results: list[dict[str, Any]]
    risk: dict[str, Any]
    operations: dict[str, Any]
    approval_decision: dict[str, Any]
    case: dict[str, Any]


def validate_node(state: OpsState) -> dict[str, Any]:
    event = state.get("event")
    if not isinstance(event, dict) or not isinstance(event.get("data"), dict):
        raise ValueError("intelligence event and data object are required")
    data = event["data"]
    required = ("sourceEventId", "orderId", "customerId", "classification")
    if any(not isinstance(data.get(k), str) or not data[k].strip() for k in required):
        raise ValueError("required intelligence fields are missing")
    if data["classification"] not in ("STANDARD", "HIGH_VALUE"):
        raise ValueError("unsupported classification")
    if not isinstance(data.get("requiresHumanApproval"), bool):
        raise ValueError("requiresHumanApproval must be boolean")
    return {"data": data}


def retrieve_policy_node(state: OpsState) -> dict[str, Any]:
    retriever = PolicyRetriever(clearance=os.getenv("POLICY_CLEARANCE", "INTERNAL"))
    return {"policy_evidence": retriever.search(event_policy_query(state["data"]), top_k=3)}


def mcp_tools_node(state: OpsState) -> dict[str, Any]:
    return {"mcp_tool_results": call_tools(select_tool_requests(state["data"]))}


def risk_node(state: OpsState) -> dict[str, Any]:
    data = state["data"]
    high = data["classification"] == "HIGH_VALUE"
    evidence = state.get("policy_evidence", [])
    tool_results = state.get("mcp_tool_results", [])
    return {"risk": {
        "riskLevel": "HIGH" if high else "NORMAL",
        "riskSignals": list(data.get("signals") or []),
        "approvalRequired": high or data["requiresHumanApproval"] or not evidence,
        "policyEvidenceFound": bool(evidence),
        "mcpToolsAvailable": bool(tool_results),
        "riskAgent": "langgraph-rules-v1",
    }}


def route_by_policy(state: OpsState) -> str:
    return "human_review" if state["risk"]["approvalRequired"] else "standard"


def human_review_node(state: OpsState) -> dict[str, Any]:
    data = state["data"]
    # LangGraph checkpoints this node before waiting. On resume, interrupt()
    # returns the supplied resume value and execution continues from this node.
    decision = interrupt({
        "kind": "HUMAN_APPROVAL_REQUIRED",
        "caseId": f"CASE-{data['sourceEventId']}",
        "orderId": data["orderId"],
        "requiredRole": "OPS_APPROVER",
        "message": "Await an authenticated approval decision event."
    })
    if not isinstance(decision, dict):
        raise ValueError("approval resume payload must be an object")
    if decision.get("decision") not in {"APPROVED", "REJECTED"}:
        raise ValueError("approval decision must be APPROVED or REJECTED")
    if decision.get("caseId") != f"CASE-{data['sourceEventId']}":
        raise ValueError("approval caseId does not match checkpoint thread")
    if not decision.get("actorId") or decision.get("actorRole") != "OPS_APPROVER":
        raise ValueError("approval actor identity and required role are missing")
    if not isinstance(decision.get("reason"), str) or not decision["reason"].strip():
        raise ValueError("approval reason is required")
    approved = decision["decision"] == "APPROVED"
    return {
        "approval_decision": decision,
        "operations": {
            "queue": "approved-next-stage" if approved else "rejected-closed",
            "priority": "P1",
            "nextStep": "Eligible for separate downstream policy evaluation" if approved
                        else "Close case as rejected; no business action taken",
            "operationsAgent": "langgraph-human-approval-resume-v1",
            "status": "APPROVED_FOR_NEXT_STAGE" if approved else "REJECTED",
        }
    }


def standard_node(state: OpsState) -> dict[str, Any]:
    return {"operations": {
        "queue": "standard-processing",
        "priority": "P3",
        "nextStep": "Continue the standard order workflow",
        "operationsAgent": "langgraph-standard-route-v1",
        "status": "RECOMMENDED",
    }}


def case_node(state: OpsState) -> dict[str, Any]:
    data, risk, operations = state["data"], state["risk"], state["operations"]
    evidence = state.get("policy_evidence", [])
    tool_results = state.get("mcp_tool_results", [])
    source_id = data["sourceEventId"]
    now = datetime.now(timezone.utc).isoformat()
    approval = risk["approvalRequired"]
    decision = state.get("approval_decision")
    if approval and decision is None:
        status = "PENDING_HUMAN_REVIEW"
    elif decision and decision["decision"] == "APPROVED":
        status = "APPROVED_FOR_NEXT_STAGE"
    elif decision:
        status = "REJECTED"
    else:
        status = "RECOMMENDED"
    return {"case": {
        "specversion": "1.0",
        "id": f"ops-case-{source_id}",
        "source": "urn:example:enterprise-operations-center:langgraph",
        "type": "com.example.enterprise.ops.case.updated.v1" if decision
                else "com.example.enterprise.ops.case.created.v1",
        "time": now,
        "data": {
            "caseId": f"CASE-{source_id}",
            "sourceEventId": source_id,
            "orderId": data["orderId"],
            "customerId": data["customerId"],
            "classification": data["classification"],
            "risk": risk,
            "policyEvidence": evidence,
            "mcpToolResults": tool_results,
            "operations": operations,
            "status": status,
            "approvalRequired": approval,
            "approvalDecision": decision,
            "actionExecuted": False,
            "supervisor": "langgraph-enterprise-ops-supervisor-v2",
            "createdAt": now,
        },
    }}


def build_graph(checkpointer=None):
    builder = StateGraph(OpsState)
    builder.add_node("validate", validate_node)
    builder.add_node("policy_retrieval", retrieve_policy_node)
    builder.add_node("mcp_tools", mcp_tools_node)
    builder.add_node("risk_assessment", risk_node)
    builder.add_node("human_review", human_review_node)
    builder.add_node("standard", standard_node)
    builder.add_node("create_case", case_node)
    builder.add_edge(START, "validate")
    builder.add_edge("validate", "policy_retrieval")
    builder.add_edge("policy_retrieval", "mcp_tools")
    builder.add_edge("mcp_tools", "risk_assessment")
    builder.add_conditional_edges(
        "risk_assessment", route_by_policy,
        {"human_review": "human_review", "standard": "standard"},
    )
    builder.add_edge("human_review", "create_case")
    builder.add_edge("standard", "create_case")
    builder.add_edge("create_case", END)
    return builder.compile(checkpointer=checkpointer)


def thread_config(case_id: str) -> dict[str, Any]:
    return {"configurable": {"thread_id": case_id}}


def start_event(graph, event: dict[str, Any]) -> dict[str, Any]:
    source_id = event.get("data", {}).get("sourceEventId")
    if not isinstance(source_id, str) or not source_id.strip():
        raise ValueError("sourceEventId is required for stable checkpoint thread")
    return graph.invoke({"event": event}, config=thread_config(f"CASE-{source_id}"))


def resume_event(graph, approval_event: dict[str, Any]) -> dict[str, Any]:
    data = approval_event.get("data", {})
    case_id = data.get("caseId")
    if not isinstance(case_id, str) or not case_id.startswith("CASE-"):
        raise ValueError("approval event has invalid caseId")
    if data.get("actionExecuted") is not False:
        raise ValueError("approval event violates actionExecuted=false invariant")
    state = graph.get_state(thread_config(case_id))
    if not state or not state.next:
        raise ValueError("no interrupted workflow is waiting for this case")
    if "human_review" not in state.next:
        raise ValueError("workflow is not paused at human approval")
    resume_data = {**data, "approvalEventId": approval_event.get("id")}
    result = graph.invoke(Command(resume=resume_data), config=thread_config(case_id))
    if "case" not in result:
        raise RuntimeError("resumed graph did not produce a case")
    return result["case"]


def _publish(producer, topic: str, key: str, payload: dict[str, Any]) -> None:
    delivery = {"ok": False, "error": None}
    def callback(error, _message):
        delivery["ok"] = error is None
        delivery["error"] = str(error) if error else None
    producer.produce(topic, key=key.encode(), value=json.dumps(payload, separators=(",", ":")).encode(),
                     on_delivery=callback)
    if producer.flush(10) or not delivery["ok"]:
        raise RuntimeError(f"Kafka output delivery failed: {delivery['error']}")


def main() -> None:
    brokers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    input_topic = os.getenv("KAFKA_INPUT_TOPIC", "ai.order.intelligence")
    case_topic = os.getenv("KAFKA_OUTPUT_TOPIC", "enterprise.ops.langgraph.cases")
    pending_topic = os.getenv("KAFKA_PENDING_TOPIC", "enterprise.ops.langgraph.pending-approval")
    dlq_topic = os.getenv("KAFKA_DLQ_TOPIC", "enterprise.ops.langgraph.dlq")
    checkpoint_path = os.getenv("LANGGRAPH_CHECKPOINT_DB", "data/langgraph-checkpoints.sqlite3")
    os.makedirs(os.path.dirname(checkpoint_path) or ".", exist_ok=True)
    consumer = Consumer({
        "bootstrap.servers": brokers,
        "group.id": os.getenv("KAFKA_GROUP_ID", "enterprise-ops-langgraph-v2"),
        "auto.offset.reset": "earliest", "enable.auto.commit": False,
    })
    producer = Producer({"bootstrap.servers": brokers, "client.id": "enterprise-ops-langgraph",
                         "enable.idempotence": True, "acks": "all"})
    from langgraph.checkpoint.sqlite import SqliteSaver
    with SqliteSaver.from_conn_string(checkpoint_path) as saver:
        graph = build_graph(checkpointer=saver)
        consumer.subscribe([input_topic])
        print(f"Persistent LangGraph consuming {input_topic}; checkpoints={checkpoint_path}")
        try:
            while True:
                msg = consumer.poll(1.0)
                if msg is None:
                    continue
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        continue
                    raise RuntimeError(str(msg.error()))
                try:
                    event = json.loads(msg.value().decode("utf-8"))
                    result = start_event(graph, event)
                    if "__interrupt__" in result:
                        interrupt_data = result["__interrupt__"][0].value
                        destination = pending_topic
                        key = interrupt_data["caseId"]
                        payload = {
                            "specversion": "1.0",
                            "id": f"approval-request-{key}",
                            "type": "com.example.enterprise.ops.approval.requested.v1",
                            "data": interrupt_data,
                        }
                    else:
                        payload = result["case"]
                        destination = case_topic
                        key = payload["data"]["caseId"]
                except (UnicodeDecodeError, json.JSONDecodeError, ValueError, KeyError) as exc:
                    destination = dlq_topic
                    key = f"{msg.topic()}-{msg.partition()}-{msg.offset()}"
                    payload = {"failureReason": str(exc), "sourceTopic": msg.topic(),
                               "sourcePartition": msg.partition(), "sourceOffset": msg.offset(),
                               "rawPayload": msg.value().decode("utf-8", errors="replace"),
                               "recordedAt": datetime.now(timezone.utc).isoformat()}
                _publish(producer, destination, key, payload)
                consumer.commit(message=msg, asynchronous=False)
                print(f"PUBLISHED {destination} key={key}")
        except KeyboardInterrupt:
            print("Stopping LangGraph supervisor.")
        finally:
            producer.flush(10)
            consumer.close()


if __name__ == "__main__":
    main()
