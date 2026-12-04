# Phase 28 — Recovery and controlled chaos drills

Phase 28 adds an **opt-in** restart drill for the local Docker Compose environment.

## Scope

- Restart the local Kafka broker and verify that the Kafka AdminClient can retrieve cluster metadata again.
- Restart PostgreSQL and verify that a new connection can execute `SELECT 1`.
- Optionally restart the event and approval consumer containers and verify that Compose reports them running.
- Record elapsed restart and readiness-probe times as a local drill result.

The script does not delete containers, volumes, topics, or database records. It does not stop or restart services unless `--execute` is supplied.

## Run a dry-run first

From the repository root:

```bash
python capstone-projects/enterprise-intelligence-operations-center/recovery_drill.py
```

## Execute the local restart drill

Start the dependencies and apply migrations first, as described in [Phase 27](PHASE-27-README.md). Then:

```bash
export TEST_POSTGRES_DSN='postgresql://app:local-only-change-me@localhost:5432/event_streaming_ai'
export KAFKA_BOOTSTRAP_SERVERS='localhost:9092'
python -m pip install -r capstone-projects/enterprise-intelligence-operations-center/postgres/requirements.txt
python capstone-projects/enterprise-intelligence-operations-center/recovery_drill.py \
  --services kafka postgres --timeout 180 --execute
```

To include runtime containers, start them with the Compose `runtime` profile and explicitly name them:

```bash
python capstone-projects/enterprise-intelligence-operations-center/recovery_drill.py \
  --services event-consumer approval-consumer --timeout 120 --execute
```

The application-container check verifies only that the container is running. It does not verify that its consumer group has rejoined, that lag is draining, or that a business workflow completed.

## Evidence and interpretation

Record the emitted JSON with the date, machine, Docker/Compose version, image versions, configuration, and test operator. Recovery time is measured from the restart command through the first successful readiness probe; it is not an SLA or an RTO guarantee.

The local Compose Kafka topology is one broker and one controller. A broker restart is therefore a process-recovery test, not broker failover, replication, quorum-loss, or multi-AZ resilience testing. PostgreSQL container restart with a persistent local volume is not database failover, backup restoration, or point-in-time recovery validation. Do not infer HA from a successful drill.

## Safety

- Run only against a disposable/local development environment.
- Do not point the script at production or shared environments.
- Never add `docker compose down -v` to this drill; that command can remove persistent volumes.
- The script uses the Compose restart operation, which restarts selected containers without recreating volumes.
- Application consumer restart is a coarse process-level test; a separate test is needed to prove offset commit, replay, and business-state recovery across a killed consumer.

## References

- [Docker Compose restart](https://docs.docker.com/reference/cli/docker/compose/restart/)
- [Confluent Kafka Python AdminClient](https://docs.confluent.io/platform/current/clients/confluent-kafka-python/html/index.html)
