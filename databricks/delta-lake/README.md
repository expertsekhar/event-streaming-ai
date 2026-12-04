# Streaming Lakehouse with Apache Spark and Delta Lake

This lab builds a local Bronze–Silver–Gold streaming lakehouse from Kafka order events. It uses Spark Structured Streaming 3.5.5 and Delta Lake 3.2.1.

## Architecture

```mermaid
flowchart LR
    K[Kafka orders.events] --> B[Bronze: raw event archive]
    B --> P[Parse and validate]
    P -->|valid| S[Silver: typed and deduplicated orders]
    P -->|invalid| Q[Quarantine: rejected records]
    S --> G[Gold: 5-minute customer metrics]
    B -. checkpoint .-> CB[(Bronze checkpoint)]
    S -. checkpoint .-> CS[(Silver checkpoint)]
    G -. checkpoint .-> CG[(Gold checkpoint)]
```

## Prerequisites

- Docker Engine and Docker Compose v2
- Python 3.10 or 3.11
- Java 17
- Repository Kafka stack
- Internet access on first run to download Maven/Ivy Spark packages

## 1. Start Kafka

From the repository root:

```bash
docker compose -f docker/kafka/docker-compose.yml up -d
docker exec esai-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic orders.events --partitions 3 --replication-factor 1
```

## 2. Create the Python environment

```bash
cd databricks/delta-lake
python -m venv .venv
```

Activate it:

- Windows PowerShell: `.venv\\Scripts\\Activate.ps1`
- macOS/Linux: `source .venv/bin/activate`

Install the pinned dependencies:

```bash
pip install -r requirements.txt
```

## 3. Start the lakehouse pipeline

From `databricks/delta-lake`:

```bash
python order_lakehouse.py
```

The first launch downloads the Spark Kafka connector and Delta Lake runtime packages. Defaults:

| Setting | Default |
|---|---|
| Kafka | `localhost:9092` |
| Input topic | `orders.events` |
| Lakehouse root | `./data/lakehouse` |
| Checkpoints | `./checkpoints` |
| Silver watermark | `10 minutes` |
| Gold watermark | `10 minutes` |
| Gold window | `5 minutes` |

Configuration can be overridden with `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_INPUT_TOPIC`, `LAKEHOUSE_ROOT`, `CHECKPOINT_ROOT`, `SILVER_WATERMARK`, `GOLD_WATERMARK`, and `GOLD_WINDOW`.

## 4. Produce events

In another terminal, from the repository root:

```bash
cd kafka/python
python -m event_app.producer --count 20
```

For Gold windows to close, send events with event timestamps that advance beyond the window end plus the watermark delay. A small burst within a single minute may not immediately produce a Gold row.

## 5. Inspect the Delta tables

Install a Delta-compatible Spark shell or use the same Python environment:

```python
from pyspark.sql import SparkSession

spark = (SparkSession.builder
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.2.1")
    .getOrCreate())

spark.read.format("delta").load("./data/lakehouse/bronze/orders").show(truncate=False)
spark.read.format("delta").load("./data/lakehouse/silver/orders").show(truncate=False)
spark.read.format("delta").load("./data/lakehouse/silver/quarantine/orders").show(truncate=False)
spark.read.format("delta").load("./data/lakehouse/gold/customer_order_5m").show(truncate=False)
```

Run inspection only after the corresponding table directory has been created by its streaming query.

## 6. Bronze, Silver, and Gold responsibilities

### Bronze

- Stores the original JSON payload.
- Preserves Kafka topic, partition, offset, key, broker timestamp, and ingestion timestamp.
- Supports replay and future reprocessing when retention and storage policies allow.

### Silver

- Parses the event envelope and nested order data.
- Converts amount to a fixed-precision decimal.
- Validates event ID, event time, order ID, customer ID, and positive amount.
- Writes invalid records to a quarantine Delta table.
- Deduplicates by order ID within the configured watermark horizon.

### Gold

- Calculates five-minute customer order counts and revenue.
- Groups by currency to prevent invalid cross-currency addition.
- Uses append mode so completed event-time windows are written as final aggregates.

## 7. Delta Lake capabilities to explore

Use the Delta transaction log and compatible Spark readers to explore:

- ACID transactions and atomic table commits.
- Schema enforcement and controlled schema evolution.
- Time travel and version history.
- Compaction and small-file management.
- Retention and vacuum policies.
- Streaming reads and writes.
- Upserts with Delta `MERGE` in a separate foreachBatch lab.

Example table history inspection:

```python
from delta.tables import DeltaTable
DeltaTable.forPath(spark, "./data/lakehouse/silver/orders").history().show(truncate=False)
```

Time travel example:

```python
spark.read.format("delta").option("versionAsOf", 0).load(
    "./data/lakehouse/silver/orders"
).show(truncate=False)
```

Version zero exists only after the first successful table commit. Do not use `VACUUM` casually in a learning or production environment; it permanently removes files no longer needed by retained versions or readers.

## 8. Recovery and operational guidance

- Each streaming query has a separate checkpoint directory.
- Preserve checkpoint directories when restarting the same query with the same logical plan.
- Use new checkpoint locations for incompatible query changes.
- The local filesystem paths are for a single-machine lab. Production should use durable shared storage supported by the deployment.
- Monitor Kafka lag, query progress, input rows per second, processing time, watermark, state-store size, failed batches, and Delta commit health.
- Configure Kafka retention and Delta retention together with replay and recovery objectives.
- The Silver deduplication horizon is bounded by the watermark; it is not an unlimited global uniqueness guarantee.
- Quarantine records need an ownership and remediation process; do not silently discard them.

## 9. Exercises

1. Add a product dimension and enrich orders with a static reference dataset.
2. Add a second CDC topic and join customer changes to orders.
3. Implement a Delta `MERGE` in `foreachBatch` to maintain a current-state table.
4. Add schema evolution tests and define compatibility rules.
5. Create daily Gold aggregates in addition to five-minute metrics.
6. Add a data-quality scorecard and alert on quarantine growth.
7. Compare event-time output with processing-time output.
8. Move the Delta root to a cloud object store and configure credentials securely.
9. Add a retention policy and test a recovery from a retained checkpoint.
10. Add a curated BI serving layer for the enterprise control tower.

## Important limitations

- This is a local learning implementation, not a production Databricks deployment.
- The sample uses a local filesystem for Delta data and checkpoints.
- The Kafka source starts at earliest only for a new checkpoint; an existing checkpoint controls offsets on restart.
- The first version assumes one event per order ID and deduplicates on that ID. If order updates are part of the domain, model event identity and order version separately instead of discarding legitimate updates.
- The schema matches the repository's Python order event sample.
- Runtime compatibility and live execution should be validated in the target environment before production use.

## Chapter alignment

Supports Change Data Capture, Real-Time Data Pipelines, Streaming Data Lakes, Spark Structured Streaming, and the End-to-End Intelligent Enterprise Platform chapters.
