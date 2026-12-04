# Production Validation and Integration Test Plan

A checked item must have an attached test result, evidence link, or named owner; documentation alone is not proof.

## Event contracts and Kafka
- [ ] Validate producers and consumers against versioned schemas.
- [ ] Test compatible schema evolution and reject incompatible changes.
- [ ] Test duplicate delivery, replay, out-of-order events, poison messages, and rebalancing.
- [ ] Verify TLS/authentication, topic ACLs, quotas, retention, replication, and min ISR.
- [ ] Demonstrate safe shutdown and offset commit behavior.

## Workflow and persistence
- [ ] Replace SQLite workflow checkpoints with a supported PostgreSQL-backed checkpointer.
- [ ] Test checkpoint persistence across pod restart and node failure.
- [ ] Test database failover, pool exhaustion, backup restore, and point-in-time recovery.
- [ ] Verify workflow migration/version compatibility and checkpoint retention.
- [ ] Prove approval replay, expiry, revocation, wrong-case, wrong-tenant, and duplicate-decision behavior.

## Action authorization
- [ ] Derive actor identity and roles from verified identity-provider claims.
- [ ] Verify approval provenance, expiry, revocation, policy version, and separation of duties.
- [ ] Re-read current business state before action execution.
- [ ] Test idempotency under concurrent duplicate requests and conflicting payloads.
- [ ] Test denied, timed-out, partially completed, and compensated actions.
- [ ] Verify domain adapters have minimum required command permissions.

## AI and retrieval controls
- [ ] Test prompt injection in event fields, retrieved documents, and tool responses.
- [ ] Verify retrieval enforces tenant/document ACLs before returning passages.
- [ ] Validate model output against strict schemas and fail closed on invalid output.
- [ ] Evaluate false positives/negatives, abstention, drift, latency, and cost.
- [ ] Verify model outage fallback and human escalation.
- [ ] Confirm the model cannot invoke write tools or change approval policy.

## Security and privacy
- [ ] Threat model, data-flow map, and trust boundaries reviewed.
- [ ] Workload identity, user authentication, authorization, secrets rotation, and key management verified.
- [ ] Image signing, SBOM, dependency scanning, and admission policy enabled.
- [ ] Pod security, network policies, egress restrictions, and runtime controls tested.
- [ ] PII minimization, log redaction, retention, deletion, and tenant isolation tested.
- [ ] Audit immutability, access monitoring, and archival verified.

## Reliability, observability, and operations
- [ ] Load test throughput, consumer lag, end-to-end latency, and scale-out behavior.
- [ ] Fault-inject Kafka, PostgreSQL, retrieval, model, and domain-adapter outages.
- [ ] Test retry budgets, backpressure, circuit breakers, DLQ replay, and reconciliation.
- [ ] Define and alert on SLOs for event processing, approval age, and action completion.
- [ ] Verify traces correlate event, workflow, case, approval, and action IDs.
- [ ] Complete disaster recovery, rollback, incident response, and on-call exercises.

## Release sign-off

| Area | Owner | Evidence / run ID | Status |
|---|---|---|---|
| Architecture and threat model | TBD | TBD | Not started |
| Data and privacy | TBD | TBD | Not started |
| Platform and SRE | TBD | TBD | Not started |
| Identity and security | TBD | TBD | Not started |
| AI/model risk | TBD | TBD | Not started |
| Business process owner | TBD | TBD | Not started |

Do not mark production-ready until critical controls are implemented and evidence is reviewed by accountable owners.
