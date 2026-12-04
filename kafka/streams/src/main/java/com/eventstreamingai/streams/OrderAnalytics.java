package com.eventstreamingai.streams;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Named;
import org.apache.kafka.streams.kstream.TimeWindows;
import org.apache.kafka.streams.kstream.Windowed;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.WindowedSerdes;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.Properties;

public final class OrderAnalytics {
    private static final ObjectMapper JSON = new ObjectMapper();

    private OrderAnalytics() { }

    public static final class CustomerAggregate {
        public long orderCount;
        public BigDecimal revenue = BigDecimal.ZERO;
        public String currency = "INR";

        public CustomerAggregate add(String eventJson) {
            try {
                JsonNode event = JSON.readTree(eventJson);
                JsonNode data = event.path("data");
                BigDecimal amount = new BigDecimal(data.path("amount").asText());
                String eventCurrency = data.path("currency").asText("INR");
                if (!"INR".equals(eventCurrency)) {
                    throw new IllegalArgumentException(
                        "This lab expects one currency per aggregate; received " + eventCurrency);
                }
                orderCount += 1;
                revenue = revenue.add(amount);
                currency = eventCurrency;
                return this;
            } catch (Exception ex) {
                throw new IllegalArgumentException("Invalid OrderCreated event", ex);
            }
        }

        public String toJson() {
            ObjectNode node = JSON.createObjectNode();
            node.put("orderCount", orderCount);
            node.put("revenue", revenue.toPlainString());
            node.put("currency", currency);
            return node.toString();
        }

        public static CustomerAggregate fromJson(String value) {
            try {
                JsonNode node = JSON.readTree(value);
                CustomerAggregate aggregate = new CustomerAggregate();
                aggregate.orderCount = node.path("orderCount").asLong();
                aggregate.revenue = new BigDecimal(node.path("revenue").asText("0"));
                aggregate.currency = node.path("currency").asText("INR");
                return aggregate;
            } catch (Exception ex) {
                throw new IllegalArgumentException("Invalid aggregate state", ex);
            }
        }
    }

    private static Serde<CustomerAggregate> aggregateSerde() {
        Serializer<CustomerAggregate> serializer =
            (topic, value) -> value == null ? null : value.toJson().getBytes(java.nio.charset.StandardCharsets.UTF_8);
        Deserializer<CustomerAggregate> deserializer =
            (topic, bytes) -> bytes == null ? null :
                CustomerAggregate.fromJson(new String(bytes, java.nio.charset.StandardCharsets.UTF_8));
        return Serdes.serdeFrom(serializer, deserializer);
    }

    public static void main(String[] args) {
        String bootstrap = System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");
        String inputTopic = System.getenv().getOrDefault("KAFKA_INPUT_TOPIC", "orders.events");
        String outputTopic = System.getenv().getOrDefault("KAFKA_OUTPUT_TOPIC", "customer.order.metrics");

        Properties properties = new Properties();
        properties.put(StreamsConfig.APPLICATION_ID_CONFIG, "event-streaming-ai-order-analytics");
        properties.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        properties.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.StringSerde.class.getName());
        properties.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.StringSerde.class.getName());
        properties.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.AT_LEAST_ONCE);
        properties.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 1000);

        StreamsBuilder builder = new StreamsBuilder();
        KStream<String, String> orders = builder.stream(
            inputTopic, Consumed.with(Serdes.String(), Serdes.String()));

        orders
            .filter((key, value) -> value != null)
            .selectKey((key, value) -> customerId(value))
            .groupByKey(Grouped.with(Serdes.String(), Serdes.String()))
            .windowedBy(TimeWindows.ofSizeAndGrace(Duration.ofMinutes(1), Duration.ofSeconds(10)))
            .aggregate(
                CustomerAggregate::new,
                (customerId, eventJson, aggregate) -> aggregate.add(eventJson),
                Materialized.with(Serdes.String(), aggregateSerde())
            )
            .toStream(Named.as("customer-windowed-order-metrics"))
            .map((windowedCustomer, aggregate) ->
                new org.apache.kafka.streams.KeyValue<>(
                    windowedCustomer.key(),
                    metricJson(windowedCustomer, aggregate)
                ))
            .to(outputTopic, Produced.with(Serdes.String(), Serdes.String()));

        KafkaStreams streams = new KafkaStreams(builder.build(), properties);
        Runtime.getRuntime().addShutdownHook(new Thread(streams::close));
        streams.start();
        System.out.printf("Kafka Streams running: %s -> %s%n", inputTopic, outputTopic);
    }

    private static String customerId(String eventJson) {
        try {
            String customerId = JSON.readTree(eventJson).path("data").path("customerId").asText();
            if (customerId.isBlank()) {
                throw new IllegalArgumentException("OrderCreated event has no customerId");
            }
            return customerId;
        } catch (Exception ex) {
            throw new IllegalArgumentException("Cannot extract customerId from event", ex);
        }
    }

    private static String metricJson(
        Windowed<String> windowedCustomer,
        CustomerAggregate aggregate
    ) {
        ObjectNode node = JSON.createObjectNode();
        node.put("customerId", windowedCustomer.key());
        node.put("windowStart", windowedCustomer.window().startTime().toString());
        node.put("windowEnd", windowedCustomer.window().endTime().toString());
        try {
            JsonNode totals = JSON.readTree(aggregate.toJson());
            node.set("metrics", totals);
            return node.toString();
        } catch (Exception ex) {
            throw new IllegalStateException("Could not serialize metrics", ex);
        }
    }
}
