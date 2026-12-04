#!/usr/bin/env python3
"""Kafka-to-Delta Bronze/Silver/Gold streaming lakehouse teaching example."""

from __future__ import annotations

import os
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import (
    col, coalesce, current_timestamp, from_json, lit, to_timestamp,
    trim, when, window
)
from pyspark.sql.types import (
    DecimalType, StringType, StructField, StructType
)


def env(name: str, default: str) -> str:
    return os.getenv(name, default)


def event_schema() -> StructType:
    data = StructType([
        StructField("orderId", StringType(), True),
        StructField("customerId", StringType(), True),
        StructField("amount", StringType(), True),
        StructField("currency", StringType(), True),
    ])
    return StructType([
        StructField("specversion", StringType(), True),
        StructField("id", StringType(), True),
        StructField("source", StringType(), True),
        StructField("type", StringType(), True),
        StructField("time", StringType(), True),
        StructField("datacontenttype", StringType(), True),
        StructField("data", data, True),
    ])


def main() -> None:
    root = env("LAKEHOUSE_ROOT", "./data/lakehouse")
    checkpoints = env("CHECKPOINT_ROOT", "./checkpoints")
    brokers = env("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    topic = env("KAFKA_INPUT_TOPIC", "orders.events")
    packages = (
        "io.delta:delta-spark_2.12:3.2.1,"
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5"
    )

    spark = (
        SparkSession.builder
        .appName("EventStreamingAI-Delta-Lakehouse")
        .master(env("SPARK_MASTER", "local[*]"))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.jars.packages", packages)
        .config("spark.sql.shuffle.partitions", env("SPARK_SHUFFLE_PARTITIONS", "3"))
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel(env("SPARK_LOG_LEVEL", "WARN"))

    bronze_path = f"{root}/bronze/orders"
    silver_path = f"{root}/silver/orders"
    quarantine_path = f"{root}/silver/quarantine/orders"
    gold_path = f"{root}/gold/customer_order_5m"

    # BRONZE: preserve the original Kafka payload and source metadata.
    kafka_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", brokers)
        .option("subscribe", topic)
        .option("startingOffsets", env("KAFKA_STARTING_OFFSETS", "earliest"))
        .option("failOnDataLoss", "true")
        .load()
    )
    bronze = kafka_stream.selectExpr(
        "CAST(key AS STRING) AS kafkaKey",
        "CAST(value AS STRING) AS rawJson",
        "topic",
        "partition",
        "offset",
        "timestamp AS kafkaTimestamp",
        "current_timestamp() AS ingestedAt",
    )
    bronze_query = (
        bronze.writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", f"{checkpoints}/bronze")
        .start(bronze_path)
    )

    # SILVER: parse, type, validate, and deduplicate using event identity.
    raw_bronze = spark.readStream.format("delta").load(bronze_path)
    parsed = (
        raw_bronze
        .withColumn("event", from_json(col("rawJson"), event_schema()))
        .select(
            col("kafkaKey"), col("topic"), col("partition"), col("offset"),
            col("kafkaTimestamp"), col("ingestedAt"),
            col("event.id").alias("eventId"),
            col("event.type").alias("eventType"),
            to_timestamp(col("event.time")).alias("eventTime"),
            col("event.data.orderId").alias("orderId"),
            col("event.data.customerId").alias("customerId"),
            col("event.data.amount").cast(DecimalType(18, 2)).alias("amount"),
            coalesce(col("event.data.currency"), lit("INR")).alias("currency"),
            col("rawJson"),
        )
    )
    valid_condition = (
        col("eventId").isNotNull()
        & col("eventTime").isNotNull()
        & col("orderId").isNotNull()
        & (trim(col("orderId")) != "")
        & col("customerId").isNotNull()
        & (trim(col("customerId")) != "")
        & col("amount").isNotNull()
        & (col("amount") > 0)
    )
    valid = parsed.filter(valid_condition)
    invalid = parsed.filter(~valid_condition)

    quarantine_query = (
        invalid.withColumn("quarantinedAt", current_timestamp())
        .writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", f"{checkpoints}/quarantine")
        .start(quarantine_path)
    )

    silver = (
        valid.withWatermark("eventTime", env("SILVER_WATERMARK", "10 minutes"))
        .dropDuplicatesWithinWatermark(["orderId"])
        .withColumn("processedAt", current_timestamp())
    )
    silver_query = (
        silver.writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", f"{checkpoints}/silver")
        .start(silver_path)
    )

    # GOLD: currency-aware customer aggregates over five-minute event-time windows.
    silver_stream = spark.readStream.format("delta").load(silver_path)
    gold = (
        silver_stream
        .withWatermark("eventTime", env("GOLD_WATERMARK", "10 minutes"))
        .groupBy(
            window(col("eventTime"), env("GOLD_WINDOW", "5 minutes")),
            col("customerId"),
            col("currency"),
        )
        .agg(
            __import__("pyspark.sql.functions", fromlist=["count"]).count(lit(1)).alias("orderCount"),
            __import__("pyspark.sql.functions", fromlist=["sum"]).sum(col("amount")).alias("totalRevenue"),
        )
        .select(
            col("window.start").alias("windowStart"),
            col("window.end").alias("windowEnd"),
            col("customerId"), col("currency"), col("orderCount"), col("totalRevenue"),
        )
    )
    gold_query = (
        gold.writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", f"{checkpoints}/gold")
        .start(gold_path)
    )

    print("Delta Lake streaming pipeline started.")
    print(f"Bronze: {bronze_path}")
    print(f"Silver: {silver_path}")
    print(f"Quarantine: {quarantine_path}")
    print(f"Gold: {gold_path}")
    print("Stop with Ctrl+C. Keep checkpoint paths to resume the same queries.")

    try:
        spark.streams.awaitAnyTermination()
    finally:
        for query in spark.streams.active:
            query.stop()
        spark.stop()


if __name__ == "__main__":
    main()
