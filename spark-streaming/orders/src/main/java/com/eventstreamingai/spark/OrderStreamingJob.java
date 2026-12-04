package com.eventstreamingai.spark;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;

import static org.apache.spark.sql.functions.*;

public class OrderStreamingJob {
    public static void main(String[] args) throws Exception {
        String brokers = env("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");
        String inputTopic = env("KAFKA_INPUT_TOPIC", "orders.events");
        String outputTopic = env("KAFKA_OUTPUT_TOPIC", "spark.customer.order.metrics");
        String checkpoint = env("SPARK_CHECKPOINT_LOCATION", "./.checkpoints/orders");
        String appName = env("SPARK_APP_NAME", "EventStreamingAI-OrderAnalytics");

        SparkSession spark = SparkSession.builder()
            .appName(appName)
            .master(env("SPARK_MASTER", "local[*]"))
            .config("spark.sql.shuffle.partitions", env("SPARK_SHUFFLE_PARTITIONS", "3"))
            .config("spark.sql.streaming.stateStore.providerClass",
                "org.apache.spark.sql.execution.streaming.state.HDFSBackedStateStoreProvider")
            .getOrCreate();
        spark.sparkContext().setLogLevel(env("SPARK_LOG_LEVEL", "WARN"));

        StructType dataSchema = new StructType()
            .add("orderId", DataTypes.StringType)
            .add("customerId", DataTypes.StringType)
            .add("amount", DataTypes.StringType)
            .add("currency", DataTypes.StringType);

        StructType eventSchema = new StructType()
            .add("specversion", DataTypes.StringType)
            .add("id", DataTypes.StringType)
            .add("source", DataTypes.StringType)
            .add("type", DataTypes.StringType)
            .add("time", DataTypes.StringType)
            .add("datacontenttype", DataTypes.StringType)
            .add("data", dataSchema);

        Dataset<Row> kafkaInput = spark.readStream()
            .format("kafka")
            .option("kafka.bootstrap.servers", brokers)
            .option("subscribe", inputTopic)
            .option("startingOffsets", "earliest")
            .option("failOnDataLoss", "true")
            .load();

        Dataset<Row> parsed = kafkaInput
            .selectExpr("CAST(value AS STRING) AS json")
            .select(from_json(col("json"), eventSchema).alias("event"))
            .select(
                col("event.data.orderId").alias("orderId"),
                col("event.data.customerId").alias("customerId"),
                col("event.data.amount").cast(DataTypes.createDecimalType(18, 2)).alias("amount"),
                coalesce(col("event.data.currency"), lit("INR")).alias("currency"),
                to_timestamp(col("event.time")).alias("eventTime")
            )
            .filter(col("orderId").isNotNull()
                .and(col("customerId").isNotNull())
                .and(col("amount").gt(0))
                .and(col("eventTime").isNotNull()));

        Dataset<Row> metrics = parsed
            .withWatermark("eventTime", "10 seconds")
            .groupBy(
                window(col("eventTime"), "1 minute"),
                col("customerId"),
                col("currency")
            )
            .agg(
                count(lit(1)).alias("orderCount"),
                sum(col("amount")).alias("totalRevenue")
            )
            .select(
                col("window.start").alias("windowStart"),
                col("window.end").alias("windowEnd"),
                col("customerId"),
                col("currency"),
                col("orderCount"),
                col("totalRevenue")
            );

        Dataset<Row> kafkaOutput = metrics.select(
            col("customerId").cast("string").alias("key"),
            to_json(struct(
                col("windowStart"),
                col("windowEnd"),
                col("customerId"),
                col("currency"),
                col("orderCount"),
                col("totalRevenue")
            )).alias("value")
        );

        spark.conf().set("spark.sql.streaming.kafka.useDeprecatedOffsetFetching", "false");
        var query = kafkaOutput.writeStream()
            .queryName("customer-order-window-metrics")
            .outputMode("append")
            .format("kafka")
            .option("kafka.bootstrap.servers", brokers)
            .option("topic", outputTopic)
            .option("checkpointLocation", checkpoint)
            .option("truncate", "false")
            .start();

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            try { query.stop(); } catch (Exception ignored) { }
            spark.stop();
        }));

        query.awaitTermination();
    }

    private static String env(String key, String fallback) {
        String value = System.getenv(key);
        return value == null || value.isBlank() ? fallback : value;
    }
}
