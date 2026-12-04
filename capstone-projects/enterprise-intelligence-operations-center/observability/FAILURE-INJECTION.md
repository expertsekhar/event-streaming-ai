# Phase 17 controlled failure-injection exercises

Run these exercises only in a disposable environment and on dedicated lab topics. Never inject malformed records into production topics.

## 1. Malformed event to DLQ

1. Create an isolated input topic and configure `KAFKA_INPUT_TOPIC` to it.
2. Start the runtime with Prometheus and OTLP configured.
3. Publish a malformed JSON record:

```bash
python failure_injection.py --topic phase17.order.intelligence.lab --scenario malformed-json
```

4. Verify the event appears in the configured DLQ topic, the source offset is committed only after DLQ publication succeeds, and `agentic_dead_letter_total{stage="event"}` increases.
5. Inspect the trace for the failure path. Confirm that logs and traces contain no raw secrets or personal data.

## 2. Invalid event contract

Publish an event with a missing required identifier:

```bash
python failure_injection.py --topic phase17.order.intelligence.lab --scenario invalid-contract
```

Verify validation fails closed and the record is routed to the DLQ.

## 3. Kafka unavailable

In a disposable Docker environment, stop the broker while the consumer is running. Observe publish/connection errors, process health, restart behavior, and whether the source offset remains uncommitted. Restart Kafka and confirm the source record is retried. Record any duplicate output and verify downstream inbox deduplication.

## 4. PostgreSQL unavailable

Stop the disposable PostgreSQL service while the runtime is attempting to checkpoint or resume. Verify the process fails visibly, no successful case event is emitted, and the source offset is not committed. Restore PostgreSQL and verify recovery from the last durable checkpoint. Do not simulate this against shared databases.

## 5. Approval replay

Publish the same approval event twice in a lab. Confirm the second attempt is rejected or routed to the approval DLQ after the workflow has completed. Record the trace IDs and ensure the action gateway still requires a separate explicit action request.

## Evidence checklist

- [ ] Scenario, environment, and exact test topic recorded
- [ ] Expected and observed behavior captured
- [ ] Source offset behavior verified
- [ ] DLQ and retry behavior verified
- [ ] Duplicate handling and idempotency verified
- [ ] Trace and metric evidence captured
- [ ] No sensitive payloads leaked to telemetry
- [ ] Recovery time and data-loss/duplication observations recorded

A successful exercise in a local lab is not proof of production resilience. Repeat with production-like replicas, authentication, network policy, load, and recovery objectives.
