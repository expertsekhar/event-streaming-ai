# Phase 26 integration validation

## What the automated end-to-end test covers

`test_phase26_end_to_end.py` uses a disposable PostgreSQL database to validate:

1. Synthetic order fixture creation.
2. Durable approval request and decision.
3. Explicit allowlisted simulated action using the matching approval event ID.
4. Order state transition and action persistence.
5. Durable approval/action outbox event creation.

It is not a test of a real Kafka broker, live LangGraph model call, MCP server, IAM provider or ERP integration. The test does not publish an actual Kafka message or invoke an external business action.

## Run against disposable PostgreSQL

Start the Phase 25 Compose infrastructure and apply migrations first. Then from the capstone directory:

```bash
export TEST_POSTGRES_DSN='postgresql://app:local-only-change-me@localhost:5432/event_streaming_ai'
python -m pip install -r requirements.txt -r postgres/requirements.txt
python -m pytest -q integration/test_phase26_end_to_end.py test_postgres_store.py test_outbox_relay.py
```

Use a dedicated disposable database. The tests create uniquely named records and apply idempotent schema migrations. Do not point them at production.

## Full broker integration still required

To validate actual Kafka relay delivery, run the outbox relay with a test broker, consume the produced events in a dedicated consumer group, verify event IDs and payloads, and confirm the source outbox rows are marked published only after broker acknowledgement. Then test the duplicate-delivery window (broker acknowledgement followed by relay crash before DB update) and confirm consumer inbox deduplication. These tests are environment-dependent and are not represented as passing by the PostgreSQL integration test.
