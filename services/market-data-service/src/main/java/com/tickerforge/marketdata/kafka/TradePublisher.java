package com.tickerforge.marketdata.kafka;

import java.util.concurrent.CompletableFuture;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

/** Serializes trade events and publishes them to the configured Kafka topic. */
@Component
public class TradePublisher {
    private final KafkaTemplate<String, String> kafka;
    private final ObjectMapper json;
    private final String topic;

    /**
     * Spring calls this constructor at startup to supply the Kafka client, JSON mapper, and configured topic
     * used for publishing trade events.
     */
    public TradePublisher(KafkaTemplate<String, String> kafka, ObjectMapper json,
                          @Value("${tickerforge.kafka.trade-topic:market-data.trades.v1}") String topic) {
        this.kafka = kafka;
        this.json = json;
        this.topic = topic;
    }

    /**
     * Called when a caller has a trade to publish, currently by the opt-in sample test. Sends the trade
     * keyed by symbol so trades for the same instrument share a partition.
     * The returned future reports the Kafka send result or failure.
     */
    public CompletableFuture<SendResult<String, String>> publish(TradeEvent trade) {
        return kafka.send(topic, trade.symbol(), json.writeValueAsString(trade));
    }
}
