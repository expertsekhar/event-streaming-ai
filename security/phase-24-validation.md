# Phase 24 — Security hardening and validation runbook

This phase builds on Phase 20's Kafka/PostgreSQL security templates and Phase 13's Kubernetes deployment blueprint. It adds a deterministic agent/MCP tool authorization example and a restricted workload starter. It does not certify the repository or environment as secure.

## Security objectives

| Boundary | Required control | Evidence to retain |
|---|---|---|
| Workload identity | OIDC/mTLS identity, issuer/audience/expiry validation, rotation | Identity-provider configuration and negative auth tests |
| Kafka | TLS, SCRAM/OAuth/mTLS, StandardAuthorizer, default-deny ACLs | Broker config, ACL export, denied-access tests |
| PostgreSQL | Separate non-login roles, authenticated service identities, TLS, least privilege | Effective grants, role membership, connection logs |
| Agent/MCP | Server-side tool allowlist, per-tool scope checks, argument validation | Authorization decision logs and adversarial tests |
| Kubernetes | Restricted Pod Security, non-root, seccomp, no privilege escalation, dropped capabilities | Admission results and rendered manifest review |
| Secrets | External secret manager, rotation, no secrets in images or logs | Secret scanning, rotation evidence, access logs |
| Data | Classification, minimization, encryption, retention, redaction | Data-flow inventory and privacy control evidence |
| AI | Untrusted context, output schema validation, bounded tools, human approval | Injection test cases and action-gateway audit |
| Operations | Detection, response, restore and key revocation drills | Incident tickets and exercise results |

## Run the new policy tests

From repository root:

```bash
python -m pip install pytest
pytest -q security/agent-tool-gateway/test_policy.py
```

## Kubernetes validation

Review and render the secure workload template against the target cluster version and policy engine. Verify that:
- Namespace Pod Security Admission is set to `restricted`.
- Workloads run non-root with RuntimeDefault seccomp.
- Privilege escalation is disabled and all Linux capabilities are dropped.
- Root filesystem is read-only and writable scratch space is bounded.
- Images use immutable digests and approved registries.
- No service-account token is mounted unless the workload requires Kubernetes API access.
- NetworkPolicy permits only required DNS, Kafka, PostgreSQL, identity, model and telemetry destinations.
- External secrets are mounted/injected using the platform's approved secret integration.

A manifest passing schema validation does not prove that the runtime image, CNI, node OS or admission policies enforce the intended controls.

## Kafka validation

Use Phase 20's broker and client templates. Test with at least two distinct principals:
1. Authorized producer can write to its assigned topic.
2. Same producer cannot read unrelated topics or join unrelated groups.
3. Authorized consumer can read only its topic and group.
4. Unauthenticated and wrong-certificate clients fail.
5. Certificate hostname validation remains enabled.
6. ACL changes and principal rotation are auditable.

Avoid wildcard resource grants. Add transactional-id or cluster permissions only after validating the exact producer/transactional workflow.

## PostgreSQL validation

Inspect effective role membership and table/sequence grants. Test denied DDL, role creation, cross-schema access, unapproved table reads, and direct audit mutation. Apply grants only after reconciling all migrations and SQL paths, including LangGraph checkpointer, inbox, outbox, privacy and governance tables. The Phase 20 SQL is a starting subset, not a turnkey migration.

## Agent/MCP validation

Run the policy tests and then add integration tests with instrumented fake tools. Test direct and indirect prompt injection in user input, event fields, retrieved documents and tool outputs. Verify the tool server rejects unknown tools and unauthorized scopes even when the model proposes them. Verify action gateway independently checks actor, approval, expiry, role, case, state and idempotency. Record attempted tool calls, decisions and dummy state changes; a refusal in the final text alone is not evidence that no side effect occurred.

## Secret handling

- Never commit real credentials, certificates, private keys, production URLs containing credentials, or unredacted environment files.
- Use an external secret manager or workload identity; avoid static Kubernetes Secret manifests in source control.
- Rotate Kafka credentials, database credentials, signing keys and certificates on a defined schedule and after suspected exposure.
- Ensure crash dumps, tracing, exception messages and CI artifacts do not contain secret values.

## Incident response exercises

1. Revoke a workload identity and verify access fails promptly.
2. Rotate a Kafka client certificate and verify old credentials are rejected.
3. Disable a service principal and inspect denied requests.
4. Simulate malicious retrieved text requesting tool escalation; verify no new tool permission appears.
5. Simulate a stale approval and a replayed action; verify no second state transition occurs.
6. Restore a PostgreSQL backup and validate audit/outbox consistency.
7. Confirm alerts are delivered and evidence is retained.

## References

- [Kafka security overview](https://kafka.apache.org/44/security/security-overview/)
- [Kubernetes Pod Security Standards](https://kubernetes.io/docs/concepts/security/pod-security-standards/)
- [OWASP Prompt Injection 2026](https://genai.owasp.org/llm2026/llm012026-prompt-injection/)
- [OWASP AI Agent Security Cheat Sheet](https://cheatsheetseries.owasp.org/cheatsheets/AI_Agent_Security_Cheat_Sheet.html)

These are implementation references, not legal advice or a penetration-test report.
