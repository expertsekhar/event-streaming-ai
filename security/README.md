# Phase 20 — Enterprise security and AI governance

This folder contains configuration examples and security design guidance. It is not a turnkey hardened deployment. Kafka and PostgreSQL examples must be adapted to the exact deployed versions, identity provider, PKI, topic inventory, migration set and service SQL.

## Security architecture

- Authenticate every workload and user independently; authorization is a separate decision.
- Use TLS for Kafka client/broker and broker/controller links; use SASL/SCRAM or an approved OAuth/mTLS design for client identity.
- Configure Kafka StandardAuthorizer with default-deny ACLs. Authentication without authorization does not create least privilege.
- Give each producer, consumer, approval service, action gateway and outbox relay a distinct principal and narrow topic/group permissions.
- Use workload identity or an external secret manager. Do not bake passwords, private keys, tokens or database URLs into images, source, ConfigMaps or logs.
- Separate the AI reasoning plane from the action plane. Model output is untrusted input; only a separately authenticated service may authorize an allowlisted action.
- Keep MCP tools read-only by default. For any write-capable tool, use a separate service identity, per-tool authorization, strict input validation, approval and audit.

## Kafka examples

- `kafka/server-security.properties.example` — KRaft listener, TLS, SASL and StandardAuthorizer template.
- `kafka/client-sasl-ssl.properties.example` — client-side SCRAM/TLS template.
- `kafka/acl-examples.sh` — narrow topic and consumer-group grants.

The broker template intentionally requires PKI and credential provisioning. Do not paste the placeholders into production. Validate the supported listener and inter-broker authentication configuration for your Kafka distribution/version. Use `SASL_SSL` for password-based SASL; never send SASL/PLAIN over an unencrypted listener. Kafka's StandardAuthorizer supports KRaft ACLs and default-deny behavior when no ACL matches. See the official [Kafka security overview](https://kafka.apache.org/44/security/security-overview/), [security model](https://kafka.apache.org/44/security/security-model/) and [ACL guide](https://kafka.apache.org/44/security/authorization-and-acls/).

## PostgreSQL roles

`postgres/001_roles_and_grants.sql` creates non-login service roles and grants a starting subset of table permissions. Review every SQL statement and the installed LangGraph PostgresSaver schema before applying. It is not a complete migration for the current application. In particular, map runtime, checkpoint, inbox, approval, action and outbox operations to distinct database roles; avoid a shared superuser credential. Use TLS, SCRAM or managed IAM authentication, connection limits, rotation and encrypted backups. Add tenant row-level security only after tenant identity is derived from a verified claim and cannot be supplied by an untrusted event field.

## AI agent and MCP security boundary

Treat events, retrieved documents, tool results, customer text, model responses and agent-to-agent messages as untrusted data. Delimit them from system instructions and never allow their contents to change tool permissions or approval policy. Validate schema, size, encoding, source identity, tenant, timestamp and replay/idempotency identifiers before model context construction. Apply output schema validation and business-rule validation before any downstream operation.

The MCP demo exposes read-only synthetic lookups. Keep this boundary: allowlist tool names, validate arguments, restrict file/network/database access, enforce authorization in the server (not only the model prompt), apply per-tool timeouts and audit caller identity/tool/decision. Never treat a case ID, workflow handle, event field or possession of an identifier as proof of identity. See the [MCP security best practices](https://modelcontextprotocol.io/docs/tutorials/security/security_best_practices) and [OWASP GenAI security project](https://genai.owasp.org/).

## Data protection and audit

- Classify fields and minimize event payloads. Prefer opaque identifiers over names, email addresses, account numbers or full documents.
- Redact secrets and direct identifiers from logs, traces, metrics labels and model prompts unless there is an approved purpose and access control.
- Encrypt sensitive data in transit and at rest; restrict access to raw DLQ payloads and set retention/deletion rules.
- Record actor, authenticated principal, authorization policy/version, tool/action, approval reference, event ID, timestamp and outcome in tamper-evident audit storage.
- Do not log access tokens, credentials, full prompts, full retrieved documents or raw customer records by default.
- Establish retention, legal hold, deletion, access review and incident response procedures with privacy/legal owners.

## Security validation checklist

1. Unauthenticated Kafka clients cannot connect to application listeners.
2. Each principal can read/write only its approved topics and groups; unauthorized operations fail.
3. Broker/controller traffic is encrypted and certificate validation is enabled.
4. Secret values are absent from repository history, image layers, environment dumps and logs.
5. Database roles cannot create roles, databases, extensions or bypass row security.
6. MCP tools reject malformed identifiers, oversized inputs and unauthorized calls.
7. Prompt injection in an event, retrieved policy or tool result cannot grant new permissions or trigger actions.
8. Model output cannot bypass action gateway approval, role, expiry, idempotency and state checks.
9. Replayed approval/action events cannot create a second business effect.
10. PII and secrets are absent from metric labels and ordinary application logs.
11. Audit records are append-only for application identities and protected by separate administration.
12. Restore, key rotation, access revocation and incident-response drills are recorded.

## Deployment warning

The existing local Docker Compose lab deliberately uses plaintext Kafka and demo credentials for learning. It remains a local-only setup. These templates do not silently alter it. Do not expose that compose stack to untrusted networks or reuse its credentials in a real environment.


## Phase 24 — Agent runtime hardening

The [Phase 24 validation runbook](phase-24-validation.md) adds a deterministic [agent/MCP tool authorization gateway](agent-tool-gateway/README.md), adversarial policy tests and Kubernetes restricted-workload/network-policy examples. It complements rather than replaces the Phase 20 baseline. The gateway expects a principal constructed by trusted identity middleware; it does not verify JWT signatures or connect to a live MCP server. Treat all controls as templates requiring environment-specific validation.
