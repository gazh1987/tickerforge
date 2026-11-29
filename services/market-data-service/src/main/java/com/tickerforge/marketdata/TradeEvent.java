package com.tickerforge.marketdata;

import java.math.BigDecimal;
import java.time.Instant;

public record TradeEvent(
        int schemaVersion,
        String symbol,
        BigDecimal price,
        long quantity,
        Instant eventTime,
        Instant ingestionTime
) {
    public TradeEvent(String symbol, BigDecimal price, long quantity, Instant eventTime, Instant ingestionTime) {
        this(1, symbol, price, quantity, eventTime, ingestionTime);
    }
}
