package com.tickerforge.marketdata.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.fail;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/** Opt-in broker test that publishes a synthetic trade and checks the exact record Kafka stored. */
@SpringBootTest(properties = {
        "spring.kafka.producer.properties[max.block.ms]=10000",
        "tickerforge.kafka.trade-topic=market-data.trades.test.v1"
})
@EnabledIfSystemProperty(named = "sampleTrade", matches = "true")
class SampleTradeKafkaTest {
    @Autowired
    private TradePublisher publisher;

    @Autowired
    private ObjectMapper json;

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    /**
     * Runs when the sampleTrade system property is true. It publishes and reads back a synthetic trade to
     * prove the configured broker preserves the expected key and payload.
     */
    @Test
    void publishesAndReadsBackTheSampleTrade() throws Exception {
        Instant ingestionTime = Instant.now();
        TradeEvent trade = new TradeEvent("AAPL", new BigDecimal("189.42"), 25,
                ingestionTime.minusSeconds(1), ingestionTime);

        RecordMetadata metadata = publisher.publish(trade).get(15, TimeUnit.SECONDS).getRecordMetadata();
        assertThat(metadata.topic()).isEqualTo("market-data.trades.test.v1");

        ConsumerRecord<String, String> record = readPublishedRecord(metadata);
        assertThat(record.key()).isEqualTo("AAPL");
        JsonNode event = json.readTree(record.value());
        assertThat(event.get("schemaVersion").intValue()).isEqualTo(1);
        assertThat(event.get("symbol").stringValue()).isEqualTo("AAPL");
        assertThat(event.get("price").decimalValue()).isEqualByComparingTo(trade.price());
        assertThat(event.get("quantity").longValue()).isEqualTo(trade.quantity());
        assertThat(event.get("eventTime").stringValue()).isEqualTo(trade.eventTime().toString());
        assertThat(event.get("ingestionTime").stringValue()).isEqualTo(trade.ingestionTime().toString());
    }

    /**
     * Called after Kafka acknowledges the send. It reads the acknowledged partition and offset so an event
     * left by a previous test run cannot satisfy the read-back check.
     */
    private ConsumerRecord<String, String> readPublishedRecord(RecordMetadata metadata) {
        TopicPartition partition = new TopicPartition(metadata.topic(), metadata.partition());
        try (var consumer = new KafkaConsumer<>(
                Map.of("bootstrap.servers", bootstrapServers, "enable.auto.commit", false),
                new StringDeserializer(), new StringDeserializer())) {
            // Seek to the acknowledged offset so records from earlier runs cannot satisfy this check.
            consumer.assign(List.of(partition));
            consumer.seek(partition, metadata.offset());
            long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
            while (System.nanoTime() < deadline) {
                for (var record : consumer.poll(Duration.ofMillis(250)).records(partition)) {
                    if (record.offset() == metadata.offset()) {
                        return record;
                    }
                }
            }
        }
        return fail("Kafka did not return the record at " + partition + " offset " + metadata.offset());
    }
}
