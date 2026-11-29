package com.tickerforge.marketdata;

import java.util.concurrent.CompletableFuture;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

@Component
public class TradePublisher {
    private final KafkaTemplate<String, String> kafka;
    private final ObjectMapper json;
    private final String topic;

    public TradePublisher(KafkaTemplate<String, String> kafka, ObjectMapper json,
                          @Value("${tickerforge.kafka.trade-topic:market-data.trades.v1}") String topic) {
        this.kafka = kafka;
        this.json = json;
        this.topic = topic;
    }

    public CompletableFuture<SendResult<String, String>> publish(TradeEvent trade) {
        return kafka.send(topic, trade.symbol(), json.writeValueAsString(trade));
    }
}
