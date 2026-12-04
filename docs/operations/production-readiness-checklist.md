# Production Readiness Checklist

Use this checklist before promoting a streaming or event-driven AI workflow beyond a local learning environment.

## Event contracts and data

- [ ] Event types, keys, schema ownership, and compatibility rules are documented.
- [ ] Event time and ingestion time are distinguished.
- [ ] Sensitive fields are classified and minimized.
- [ ] Retention, replay, deletion, and archival behavior are defined.

## Delivery and processing

- [ ] Delivery semantics are explicitly documented.
- [ ] Consumers are idempotent or have a documented deduplication strategy.
- [ ] Ordering assumptions and partition keys are validated.
- [ ] Retry, backoff, timeout, and dead-letter policies are defined.
- [ ] Checkpointing and recovery have been tested.
- [ ] Replay cannot unintentionally repeat external side effects.

## Security and governance

- [ ] Least-privilege identities and topic/database permissions are configured.
- [ ] Secrets are managed outside source control.
- [ ] Encryption in transit and at rest are configured where required.
- [ ] Audit records capture sensitive actions and approvals.
- [ ] Data residency, privacy, and retention obligations are reviewed.

## AI workflow controls

- [ ] Retrieved content and event payloads are treated as untrusted.
- [ ] Tool access is allow-listed and scoped to the task.
- [ ] Action authorization is enforced outside the model.
- [ ] High-impact operations require suitable approval.
- [ ] Model, prompt, policy, and retrieval versions are traceable.
- [ ] Prompt injection, data leakage, and unsafe tool-use scenarios are tested.
- [ ] Timeouts, token budgets, rate limits, and fallback behavior are configured.

## Operations

- [ ] Dashboards cover throughput, latency, consumer lag, errors, and saturation.
- [ ] Logs and traces carry correlation identifiers.
- [ ] Alerts have owners and runbooks.
- [ ] Capacity and cost assumptions are documented.
- [ ] Backup, disaster recovery, and incident response are tested.
