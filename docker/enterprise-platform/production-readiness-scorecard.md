# Production Readiness Scorecard

This scorecard is an evidence checklist, not a certification. Mark a control PASS only when target-environment evidence is attached to the release record.

| Domain | Minimum evidence before production | Status |
|---|---|---|
| Architecture | Approved HLD/LLD, dependency map, trust boundaries, threat model | NOT ASSESSED |
| Kafka | Multi-broker topology, replication/min-ISR, TLS/auth, ACL negative tests, lag alerts, restore/replay test | NOT ASSESSED |
| PostgreSQL | HA/failover, TLS, least-privilege roles, migration rollback, backup restore, PITR evidence | NOT ASSESSED |
| Agent runtime | Verified identity, scoped tools, prompt-injection tests, durable checkpoints, bounded retries/timeouts | NOT ASSESSED |
| Human approval | Separation of duties, expiry/revocation, audit, replay/idempotency tests | NOT ASSESSED |
| Action gateway | Independent authorization, idempotency, transaction/outbox, downstream reconciliation, compensation test | NOT ASSESSED |
| Data governance | Classification, lineage, retention, privacy rights workflow, access review | NOT ASSESSED |
| AI governance | Model/prompt registry, eval evidence, risk approval, drift monitoring, rollback | NOT ASSESSED |
| Observability | Traces, metrics, logs, consumer lag, SLOs, actionable alerts, dashboard freshness | NOT ASSESSED |
| Security | SAST, dependency and secret scans, image scan, SBOM, signed provenance, penetration test | NOT ASSESSED |
| Delivery | Protected branches, CI required checks, artifact promotion, change approvals, rollback rehearsal | NOT ASSESSED |
| Resilience | RTO/RPO, capacity test, chaos/failure exercise, DR restore and failover evidence | NOT ASSESSED |
| Operations | On-call ownership, runbooks, incident process, support model, cost controls | NOT ASSESSED |

## Suggested release gates

1. No unresolved Critical/High security findings without formally accepted risk.
2. All required CI checks green on the exact release commit.
3. Database migrations tested against a production-like restored copy and rollback/forward-fix plan approved.
4. Load, soak, failover and recovery tests meet agreed SLO/RTO/RPO.
5. External tool calls are authenticated and authorized server-side; model output never supplies privilege.
6. No live action is enabled until end-to-end approval, audit, idempotency and reconciliation tests pass.
7. Operations, security, data governance and business owners sign the deployment record.

Do not assign an overall readiness percentage until each control has an owner, evidence link, criticality and approved weighting. Checklist completion is not a security or reliability guarantee.
