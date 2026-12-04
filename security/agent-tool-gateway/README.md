# Agent and MCP Tool Authorization Gateway

A small deterministic policy boundary for model-originated tool requests. It demonstrates deny-by-default tool selection, verified-principal contracts, scope checks, exact argument schemas, bounded payloads and a read-only tool allowlist.

## Run tests

```bash
python -m pip install pytest
pytest -q security/agent-tool-gateway/test_policy.py
```

Run from the repository root. The module has no third-party runtime dependency.

## Trust contract

- The identity middleware must validate token signature, issuer, audience, expiry, key rotation and required claims before constructing `VerifiedPrincipal`.
- Do not create a principal from event fields, user-supplied JSON, model output or a case identifier.
- The `issuer` check in this sample is only a minimal guard; it does not cryptographically validate tokens.
- The gateway authorizes but does not execute tools. The MCP server must independently enforce the same identity and scope at its own boundary.
- Only three read-only example tool names exist. There are no write, shell, arbitrary SQL, arbitrary URL or filesystem tools.
- A model request cannot grant itself a role, scope, approval or permission. High-impact writes remain in the separately authenticated action gateway and require the approval controls described by the capstone.

## Adversarial cases

Tests cover unknown tools, unauthenticated identities, missing scopes, extra/hostile argument names, nested arguments, oversized input and attempted model privilege escalation. These are deterministic policy tests, not a full prompt-injection benchmark or penetration test.

## Production requirements

Integrate enterprise OIDC/OAuth verification, tenant-bound authorization, policy decision logging, per-tool rate limits/timeouts, output schema validation, downstream authorization, secret isolation and tamper-evident audit. Re-check authorization immediately before every side effect. Treat all event, retrieval and tool output as untrusted data. Prompt injection cannot be reliably eliminated by prompt wording or input filters; constrain capabilities so a successful injection cannot gain privileged execution.
