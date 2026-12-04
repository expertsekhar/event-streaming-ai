"""Consume approval events and resume persisted LangGraph workflow threads."""
from __future__ import annotations
import json, os
from datetime import datetime, timezone
from confluent_kafka import Consumer, KafkaError, Producer
from langgraph.checkpoint.sqlite import SqliteSaver
from langgraph_ops import build_graph, resume_event

def publish(producer, topic, key, payload):
    delivery={"ok":False,"error":None}
    def callback(error,_message):
        delivery["ok"]=error is None; delivery["error"]=str(error) if error else None
    producer.produce(topic,key=key.encode(),value=json.dumps(payload,separators=(",",":")).encode(),on_delivery=callback)
    if producer.flush(10) or not delivery["ok"]:
        raise RuntimeError(f"case publication failed: {delivery['error']}")

def main():
    brokers=os.getenv("KAFKA_BOOTSTRAP_SERVERS","localhost:9092")
    checkpoint_path=os.getenv("LANGGRAPH_CHECKPOINT_DB","data/langgraph-checkpoints.sqlite3")
    approval_topic=os.getenv("KAFKA_APPROVAL_TOPIC","enterprise.ops.approvals")
    output_topic=os.getenv("KAFKA_RESUMED_CASE_TOPIC","enterprise.ops.langgraph.cases")
    dlq_topic=os.getenv("KAFKA_APPROVAL_DLQ_TOPIC","enterprise.ops.langgraph.approval-dlq")
    consumer=Consumer({"bootstrap.servers":brokers,"group.id":os.getenv("KAFKA_APPROVAL_GROUP_ID","enterprise-ops-approval-resumer-v1"),"auto.offset.reset":"earliest","enable.auto.commit":False})
    producer=Producer({"bootstrap.servers":brokers,"client.id":"enterprise-ops-resumer","enable.idempotence":True,"acks":"all"})
    os.makedirs(os.path.dirname(checkpoint_path) or ".",exist_ok=True)
    with SqliteSaver.from_conn_string(checkpoint_path) as saver:
        graph=build_graph(checkpointer=saver); consumer.subscribe([approval_topic])
        print(f"Approval resumer consuming {approval_topic}; checkpoint DB={checkpoint_path}")
        try:
            while True:
                msg=consumer.poll(1.0)
                if msg is None: continue
                if msg.error():
                    if msg.error().code()==KafkaError._PARTITION_EOF: continue
                    raise RuntimeError(str(msg.error()))
                try:
                    event=json.loads(msg.value().decode("utf-8")); data=event.get("data",{})
                    if event.get("type")!="com.example.enterprise.ops.approval.decision.v1": raise ValueError("unsupported approval event type")
                    if data.get("actorRole") not in {"OPS_APPROVER","RISK_APPROVER","OPS_ADMIN"}: raise ValueError("approval role is not recognized")
                    if not data.get("actorId") or not data.get("reason"): raise ValueError("approval actor and reason are required")
                    payload=resume_event(graph,event); destination=output_topic; key=payload["data"]["caseId"]
                except (UnicodeDecodeError,json.JSONDecodeError,ValueError,KeyError) as exc:
                    destination=dlq_topic; key=f"{msg.topic()}-{msg.partition()}-{msg.offset()}"
                    payload={"failureReason":str(exc),"sourceTopic":msg.topic(),"sourcePartition":msg.partition(),"sourceOffset":msg.offset(),"rawPayload":msg.value().decode("utf-8",errors="replace"),"recordedAt":datetime.now(timezone.utc).isoformat()}
                publish(producer,destination,key,payload); consumer.commit(message=msg,asynchronous=False)
                print(f"PUBLISHED {destination} key={key}")
        except KeyboardInterrupt: print("Stopping approval resumer.")
        finally: producer.flush(10); consumer.close()
if __name__=="__main__": main()
