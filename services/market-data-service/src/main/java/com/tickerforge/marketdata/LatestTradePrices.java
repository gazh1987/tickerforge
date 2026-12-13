package com.tickerforge.marketdata;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import org.springframework.stereotype.Component;

/** Holds the most recent observed trade per symbol for local price lookups. */
@Component
class LatestTradePrices {
    // Temporary, process-local store for the price endpoint. In EP-03, a Kafka consumer
    // will maintain the latest prices in Redis so service instances can share them.
    private final ConcurrentMap<String, Price> prices = new ConcurrentHashMap<>();

    /** Atomically keeps the existing price unless the incoming trade has a later source timestamp. */
    void update(Price incoming) {
        prices.merge(incoming.symbol(), incoming,
                (current, candidate) -> candidate.tradeTime().isAfter(current.tradeTime()) ? candidate : current);
    }

    /** Returns the stored price for a symbol, or null until one is available. */
    Price find(String symbol) {
        return prices.get(symbol);
    }

    record Price(String symbol, BigDecimal price, Instant tradeTime, String feed) {}
}
