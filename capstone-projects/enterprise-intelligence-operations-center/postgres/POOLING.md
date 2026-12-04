# PostgreSQL connection pooling

The reference runtime opens short-lived psycopg connections through `postgres_store.connect()`. At scale, a connection pooler can protect PostgreSQL from connection storms caused by many consumer replicas.

A sample PgBouncer configuration is provided in `pgbouncer.ini.example`. Values are starting examples, not a capacity prescription. Calculate the total server connection budget across every pooler instance, service, migration job, monitoring client and administrative connection.

Transaction pooling reassigns server connections at transaction boundaries. It is not transparent for applications that depend on session state, session-level advisory locks, temporary tables, LISTEN/NOTIFY patterns, or other session-bound features. Test the exact psycopg and LangGraph PostgresSaver usage before enabling transaction pooling; session pooling may be required for a compatibility-sensitive component. <httpscape>

Keep LangGraph checkpoint writes and approval/action/outbox transactions atomic at the application boundary. Do not hold a DB transaction open while waiting for Kafka, model inference, or human approval. Set connection, statement, lock, and pool-wait timeouts. Monitor active/idle connections, pool wait time, transaction duration, lock waits, deadlocks, WAL volume, replication lag and checkpoint table growth.

A production design should use managed PostgreSQL HA or a tested primary/standby setup, point-in-time recovery, encrypted backups, restore drills, connection limits, least-privilege roles, and a documented failover runbook.
