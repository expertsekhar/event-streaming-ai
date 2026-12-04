"""LangGraph supervisor with local policy retrieval for enterprise operations.

Retrieval uses TF-IDF sparse vectors over an access-filtered local policy corpus.
Specialist decisions remain deterministic; no LLM, MCP tool, approval authority,
or external business action is invoked by this module.
"""
from __future__ import annotations

import json
import os
from datetime import datetime, timezone
from typing import Any, TypedDict

from confluent_kafka import Consumer, KafkaError, Producer
from langgraph.graph import END, START, StateGraph
from policy_rag import PolicyRetriever, event_policy_query
from mcp_client import call_tools, select_tool_requests


class OpsState(TypedDict, total=False):
    event: dict[str, Any]
    data: dict[str, Any]
    policy_evidence: list[dict[str, Any]]
    mcp_tool_results: list[dict[str, Any]]
    risk: dict[str, Any]
    operations: dict[str, Any]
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
    """Retrieve authorized policy passages before the risk specialist evaluates."""
    clearance = os.getenv("POLICY_CLEARANCE", "INTERNAL")
    retriever = PolicyRetriever(clearance=clearance)
    query = event_policy_query(state["data"])
    evidence = retriever.search(query, top_k=3)
    return {"policy_evidence": evidence}


def mcp_tools_node(state: OpsState) -> dict[str, Any]:
    """Invoke only the allowlisted read-only MCP tools selected for this event."""
    requests = select_tool_requests(state["data"])
    return {"mcp_tool_results": call_tools(requests)}


def risk_node(state: OpsState) -> dict[str, Any]:
    data = state["data"]
    high = data["classification"] == "HIGH_VALUE"
    evidence = state.get("policy_evidence", [])
    tool_results = state.get("mcp_tool_results", [])
    # Fail closed: absent policy evidence requires a human review.
    approval_required = high or data["requiresHumanApproval"] or not evidence
    return {"risk": {
        "riskLevel": "HIGH" if high else "NORMAL",
        "riskSignals": list(data.get("signals") or []),
        "approvalRequired": approval_required,
        "policyEvidenceFound": bool(evidence),
        "mcpToolsAvailable": bool(tool_results),
        "riskAgent": "langgraph-rules-v1",
    }}


def route_by_policy(state: OpsState) -> str:
    return "human_review" if state["risk"]["approvalRequired"] else "standard"


def human_review_node(state: OpsState) -> dict[str, Any]:
    return {"operations": {
        "queue": "human-review",
        "priority": "P1",
        "nextStep": "Obtain authorized human review before fulfillment",
        "operationsAgent": "langgraph-human-review-route-v1",
    }}


def standard_node(state: OpsState) -> dict[str, Any]:
    return {"operations": {
        "queue": "standard-processing",
        "priority": "P3",
        "nextStep": "Continue the standard order workflow",
        "operationsAgent": "langgraph-standard-route-v1",
    }}


def case_node(state: OpsState) -> dict[str, Any]:
    data, risk, operations = state["data"], state["risk"], state["operations"]
    evidence = state.get("policy_evidence", [])
    tool_results = state.get("mcp_tool_results", [])
    source_id = data["sourceEventId"]
    now = datetime.now(timezone.utc).isoformat()
    approval = risk["approvalRequired"]
    return {"case": {
        "specversion": "1.0",
        "id": f"ops-case-{source_id}",
        "source": "urn:example:enterprise-operations-center:langgraph",
        "type": "com.example.enterprise.ops.case.created.v1",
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
            "status": "PENDING_HUMAN_REVIEW" if approval else "RECOMMENDED",
            "approvalRequired": approval,
            "actionExecuted": False,
            "supervisor": "langgraph-enterprise-ops-supervisor-v1",
            "createdAt": now,
        },
    }}


def build_graph():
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
        "risk_assessment",
        route_by_policy,
        {"human_review": "human_review", "standard": "standard"},
    )
    builder.add_edge("human_review", "create_case")
    builder.add_edge("standard", "create_case")
    builder.add_edge("create_case", END)
    return builder.compile()


def process_event(graph, event: dict[str, Any]) -> dict[str, Any]:
    result = graph.invoke({"event": event})
    return result["case"]


def main() -> None:
    brokers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    input_topic = os.getenv("KAFKA_INPUT_TOPIC", "ai.order.intelligence")
    output_topic = os.getenv("KAFKA_OUTPUT_TOPIC", "enterprise.ops.langgraph.cases")
    dlq_topic = os.getenv("KAFKA_DLQ_TOPIC", "enterprise.ops.langgraph.dlq")
    consumer = Consumer({
        "bootstrap.servers": brokers,
        "group.id": os.getenv("KAFKA_GROUP_ID", "enterprise-ops-langgraph-v1"),
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    producer = Producer({
        "bootstrap.servers": brokers,
        "client.id": "enterprise-ops-langgraph-supervisor",
        "enable.idempotence": True,
        "acks": "all",
    })
    graph = build_graph()
    consumer.subscribe([input_topic])
    print(f"LangGraph supervisor consuming {input_topic}; cases -> {output_topic}")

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
                payload = process_event(graph, event)
                destination = output_topic
                key = payload["data"]["caseId"]
            except (UnicodeDecodeError, json.JSONDecodeError, ValueError, KeyError) as exc:
                destination = dlq_topic
                key = f"{msg.topic()}-{msg.partition()}-{msg.offset()}"
                payload = {
                    "failureReason": str(exc),
                    "sourceTopic": msg.topic(),
                    "sourcePartition": msg.partition(),
                    "sourceOffset": msg.offset(),
                    "rawPayload": msg.value().decode("utf-8", errors="replace"),
                    "recordedAt": datetime.now(timezone.utc).isoformat(),
                }

            delivery = {"ok": False, "error": None}

            def on_delivery(error, _message):
                delivery["ok"] = error is None
                delivery["error"] = str(error) if error else None

            producer.produce(
                destination,
                key=key.encode("utf-8"),
                value=json.dumps(payload, separators=(",", ":")).encode("utf-8"),
                on_delivery=on_delivery,
            )
            remaining = producer.flush(10)
            if remaining or not delivery["ok"]:
                raise RuntimeError("Kafka output delivery failed: " + str(delivery["error"]))
            consumer.commit(message=msg, asynchronous=False)
            print(f"PUBLISHED {destination} key={key}")
    except KeyboardInterrupt:
        print("Stopping LangGraph supervisor.")
    finally:
        producer.flush(10)
        consumer.close()


if __name__ == "__main__":
    main()
