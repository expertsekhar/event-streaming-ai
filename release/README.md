# Release engineering

## Versioning

Use semantic versioning for tagged reference-platform releases:

- MAJOR: incompatible public interfaces, event contracts or persistence migrations.
- MINOR: backward-compatible capabilities or examples.
- PATCH: backward-compatible corrections and documentation fixes.

A tag identifies source, not proof of a production-ready deployment.

## Candidate release checklist

1. Confirm CI green on the exact commit SHA.
2. Review migration order and test migrations on a fresh disposable database and a copy of the previous release schema.
3. Run local Compose configuration validation and build the runtime image.
4. Run deterministic tests and PostgreSQL-gated integration tests.
5. Run the Kafka broker integration/replay tests in an isolated test environment.
6. Run load, soak, failure recovery and restore tests against a production-like topology.
7. Scan dependencies and image; review vulnerabilities and exceptions.
8. Generate an SBOM, record image digest, and attest build provenance.
9. Attach configuration, runbooks, test reports, known limitations and rollback/forward-fix plan.
10. Obtain engineering, security, operations, data-governance and business approvals.

## Release artifacts

For each release retain:
- Git tag and immutable source commit.
- Container image digest (never rely on a mutable tag alone).
- SBOM and vulnerability scan report.
- Build provenance attestation.
- Test results and migration evidence.
- Deployment configuration version and approval record.

GitHub artifact attestations can establish build provenance and can associate an SBOM with an artifact. Configure the necessary token permissions only in a dedicated release workflow, not the general test workflow. See [GitHub artifact attestations](https://docs.github.com/en/actions/how-tos/secure-your-work/use-artifact-attestations/use-artifact-attestations).

## Rollback policy

Application rollback is not equivalent to database rollback. For destructive or incompatible schema changes, prefer expand/migrate/contract and a forward-fix plan. Restore data only through a rehearsed backup/PITR procedure. Never automatically reverse business actions based solely on a deployment rollback.
