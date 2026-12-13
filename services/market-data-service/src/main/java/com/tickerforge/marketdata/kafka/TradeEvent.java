package com.tickerforge.marketdata.kafka;

import java.math.BigDecimal;
import java.time.Instant;

/**
 * Versioned trade payload published to Kafka.
 *
 * @param schemaVersion version of the serialized event contract
 * @param symbol instrument symbol and Kafka record key
 * @param price trade price
 * @param quantity number of shares traded
 * @param eventTime source timestamp for execution of the trade
 * @param ingestionTime timestamp when TickerForge received the trade
 */
public record TradeEvent(
        int schemaVersion,
        String symbol,
        BigDecimal price,
        long quantity,
        Instant eventTime,
        Instant ingestionTime
) {
    /**
     * Called when constructing a trade with the current schema. It sets the version automatically so callers
     * can supply only the trade data and timestamps.
     */
    public TradeEvent(String symbol, BigDecimal price, long quantity, Instant eventTime, Instant ingestionTime) {
        this(1, symbol, price, quantity, eventTime, ingestionTime);
    }
}
