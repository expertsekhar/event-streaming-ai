# Phase 18 recovery and high-availability runbook

This is a decision-support template. Adapt owners, contacts, thresholds, regions, and commands to the deployed environment before operational use.

## Kafka broker or network outage

1. Alert on unavailable brokers, produce failures, under-replicated partitions, and consumer lag.
2. Stop or rate-limit upstream producers if the bounded buffer and retry budget are exhausted.
3. Confirm broker quorum and controller health; do not delete or recreate topics as a recovery shortcut.
4. Restore connectivity and verify ISR, leader election, and producer acknowledgements.
5. Allow consumers to resume from committed offsets; monitor duplicates and DLQ growth.
6. Reconcile critical business events using stable event IDs and consumer inbox records.

## Consumer crash or rebalance storm

1. Check pod restarts, heartbeat/session timeout, processing duration, and partition assignment.
2. Ensure in-flight work is bounded and source offsets are not committed before durable output acknowledgement.
3. Scale down only after draining or safely abandoning in-flight work.
4. Restart with cooperative/sticky assignment where supported and tune poll interval against measured processing time.
5. Verify no partition has a growing oldest-message age after the group stabilizes.

## PostgreSQL saturation or failover

1. Inspect connection pool wait, server connection count, active transactions, lock waits, CPU, I/O, WAL and replica lag.
2. Apply backpressure to consumers before exhausting database connections.
3. Verify primary health and promote only through the managed HA/failover procedure.
4. Reconnect with bounded exponential backoff and jitter; avoid synchronized reconnect storms.
5. Verify checkpoint, approval, action, inbox, and outbox durability after failover.
6. Reconcile outbox rows not marked published; duplicates are possible and must be deduplicated by event ID.

## Recovery objectives and validation

Define and test:
- RTO for Kafka, PostgreSQL, consumers, policy retrieval, and model dependencies.
- RPO for event acceptance, checkpoints, approvals, action audit, and outbox.
- Maximum acceptable consumer lag and oldest-event age.
- Maximum DB connection budget and per-workflow concurrency.
- Replay authorization, retention, and DLQ redrive policy.

Do not claim zero data loss or exactly-once end-to-end effects from producer idempotence alone. The architecture spans multiple independent transactional systems; use durable outbox/inbox patterns, stable IDs, idempotent state transitions, and reconciliation.
