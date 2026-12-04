package com.eventstreamingai.flink;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.eventtime.SerializableTimestampAssigner;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.state.CheckpointConfig;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.Properties;

public class OrderIntelligenceJob {
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final OutputTag<String> ALERTS = new OutputTag<String>("high-value-order-alerts") {};

    public static void main(String[] args) throws Exception {
        String brokers = System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");
        String inputTopic = System.getenv().getOrDefault("KAFKA_INPUT_TOPIC", "orders.events");
        String metricsTopic = System.getenv().getOrDefault("KAFKA_METRICS_TOPIC", "flink.customer.order.metrics");
        String alertsTopic = System.getenv().getOrDefault("KAFKA_ALERTS_TOPIC", "flink.order.alerts");
        String groupId = System.getenv().getOrDefault("KAFKA_GROUP_ID", "flink-order-intelligence");

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        env.enableCheckpointing(10_000L);
        env.getCheckpointConfig().setCheckpointingMode(
            org.apache.flink.streaming.api.CheckpointingMode.EXACTLY_ONCE);
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(5_000L);
        env.getCheckpointConfig().setCheckpointTimeout(60_000L);
        env.getCheckpointConfig().setExternalizedCheckpointRetention(
            CheckpointConfig.ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION);

        KafkaSource<String> source = KafkaSource.<String>builder()
            .setBootstrapServers(brokers)
            .setTopics(inputTopic)
            .setGroupId(groupId)
            .setStartingOffsets(OffsetsInitializer.earliest())
            .setValueOnlyDeserializer(new SimpleStringSchema())
            .build();

        WatermarkStrategy<String> watermarks = WatermarkStrategy
            .<String>forBoundedOutOfOrderness(Duration.ofSeconds(10))
            .withTimestampAssigner(new SerializableTimestampAssigner<String>() {
                @Override
                public long extractTimestamp(String json, long recordTimestamp) {
                    try {
                        return Instant.parse(MAPPER.readTree(json).path("time").asText()).toEpochMilli();
                    } catch (Exception e) {
                        throw new IllegalArgumentException("Invalid event time in order event", e);
                    }
                }
            });

        DataStream<String> events = env.fromSource(source, watermarks, "orders-kafka-source");

        SingleOutputStreamOperator<OrderEvent> validOrders = events
            .process(new ProcessFunction<String, OrderEvent>() {
                @Override
                public void processElement(String json, Context ctx, Collector<OrderEvent> out) throws Exception {
                    JsonNode root = MAPPER.readTree(json);
                    JsonNode data = root.path("data");
                    String id = data.path("orderId").asText();
                    String customer = data.path("customerId").asText();
                    String amountText = data.path("amount").asText();
                    String currency = data.path("currency").asText("INR");
                    if (id.isBlank() || customer.isBlank() || amountText.isBlank()) {
                        return;
                    }
                    BigDecimal amount = new BigDecimal(amountText);
                    if (amount.signum() <= 0) {
                        return;
                    }
                    long eventTime = Instant.parse(root.path("time").asText()).toEpochMilli();
                    OrderEvent event = new OrderEvent(id, customer, amount, currency, eventTime);
                    if (amount.compareTo(new BigDecimal("10000.00")) >= 0) {
                        ctx.output(ALERTS, MAPPER.writeValueAsString(new Alert(
                            id, customer, amount.toPlainString(), currency, "HIGH_VALUE_ORDER", eventTime)));
                    }
                    out.collect(event);
                }
            });

        DataStream<String> metrics = validOrders
            .keyBy(order -> order.customerId)
            .window(TumblingEventTimeWindows.of(Time.minutes(1)))
            .aggregate(new OrderAggregate(), new ProcessWindowFunction<Accumulator, String, String, TimeWindow>() {
                @Override
                public void process(String customerId, Context context, Iterable<Accumulator> aggregates,
                                    Collector<String> out) throws Exception {
                    Accumulator result = aggregates.iterator().next();
                    result.windowStart = context.window().getStart();
                    result.windowEnd = context.window().getEnd();
                    out.collect(MAPPER.writeValueAsString(result));
                }
            });

        KafkaSink<String> metricsSink = sink(brokers, metricsTopic);
        KafkaSink<String> alertsSink = sink(brokers, alertsTopic);

        metrics.sinkTo(metricsSink).name("customer-metrics-kafka-sink");
        validOrders.getSideOutput(ALERTS).sinkTo(alertsSink).name("high-value-alerts-kafka-sink");

        env.execute("Event Streaming AI - Flink Order Intelligence");
    }

    private static KafkaSink<String> sink(String brokers, String topic) {
        return KafkaSink.<String>builder()
            .setBootstrapServers(brokers)
            .setRecordSerializer(KafkaRecordSerializationSchema.builder()
                .setTopic(topic)
                .setValueSerializationSchema(new SimpleStringSchema())
                .build())
            .setDeliveryGuarantee(org.apache.flink.connector.base.DeliveryGuarantee.AT_LEAST_ONCE)
            .build();
    }

    public static class OrderEvent {
        public String orderId;
        public String customerId;
        public BigDecimal amount;
        public String currency;
        public long eventTime;

        public OrderEvent() {}
        public OrderEvent(String orderId, String customerId, BigDecimal amount, String currency, long eventTime) {
            this.orderId = orderId;
            this.customerId = customerId;
            this.amount = amount;
            this.currency = currency;
            this.eventTime = eventTime;
        }
    }

    public static class Accumulator {
        public String customerId;
        public String currency;
        public long orderCount;
        public BigDecimal revenue = BigDecimal.ZERO;
        public long windowStart;
        public long windowEnd;
    }

    public static class OrderAggregate implements AggregateFunction<OrderEvent, Accumulator, Accumulator> {
        @Override
        public Accumulator createAccumulator() { return new Accumulator(); }

        @Override
        public Accumulator add(OrderEvent event, Accumulator acc) {
            if (acc.customerId == null) {
                acc.customerId = event.customerId;
                acc.currency = event.currency;
            }
            if (!acc.currency.equals(event.currency)) {
                throw new IllegalArgumentException("Mixed currencies in one customer window are not supported");
            }
            acc.orderCount++;
            acc.revenue = acc.revenue.add(event.amount);
            return acc;
        }

        @Override
        public Accumulator getResult(Accumulator acc) { return acc; }

        @Override
        public Accumulator merge(Accumulator left, Accumulator right) {
            if (left.customerId == null) return right;
            if (right.customerId == null) return left;
            if (!left.currency.equals(right.currency)) {
                throw new IllegalArgumentException("Cannot merge different currencies");
            }
            left.orderCount += right.orderCount;
            left.revenue = left.revenue.add(right.revenue);
            return left;
        }
    }

    public static class Alert {
        public String orderId;
        public String customerId;
        public String amount;
        public String currency;
        public String alertType;
        public long eventTime;
        public Alert(String orderId, String customerId, String amount, String currency, String alertType, long eventTime) {
            this.orderId = orderId;
            this.customerId = customerId;
            this.amount = amount;
            this.currency = currency;
            this.alertType = alertType;
            this.eventTime = eventTime;
        }
    }
}
