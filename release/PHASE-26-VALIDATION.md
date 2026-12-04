# Phase 26 validation record

## Added validation assets

- PostgreSQL-backed end-to-end approval/action/outbox test.
- Integration test execution guide and clear boundary statement.
- Release engineering and semantic-versioning checklist.
- Source-bundle SHA-256 manifest generator.

## Execution status

The repository changes are committed as source artifacts. No claim is made that the PostgreSQL integration test, live Kafka relay, Docker image build, Compose environment, performance benchmark, vulnerability scan, or release attestation has run successfully in a target environment.

The GitHub Actions workflow is configured to run deterministic tests and static compilation on pushes and pull requests. Its actual run status must be inspected in the repository Actions tab after commit.

## Remaining external evidence

- TEST_POSTGRES_DSN against disposable PostgreSQL.
- Kafka broker relay/consumer integration and duplicate replay test.
- Docker Compose config validation and image build.
- Benchmark output with topology, partition count, payload size, compression and hardware recorded.
- Container/dependency vulnerability report and SBOM.
- Backup restore, failover, RTO/RPO and load/soak reports.
