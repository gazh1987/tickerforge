package com.tickerforge.marketdata.price;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import org.springframework.stereotype.Component;

/** Holds the most recent observed trade per symbol for local price lookups. */
@Component
public class LatestTradePrices {
    // Temporary, process-local store for the price endpoint. In EP-03, a Kafka consumer
    // will maintain the latest prices in Redis so service instances can share them.
    private final ConcurrentMap<String, Price> prices = new ConcurrentHashMap<>();

    /**
     * Called when a trade arrives from REST or WebSocket. It atomically keeps the later source timestamp so a
     * delayed update cannot roll the price back.
     */
    public void update(Price incoming) {
        prices.merge(incoming.symbol(), incoming,
                (current, candidate) -> candidate.tradeTime().isAfter(current.tradeTime()) ? candidate : current);
    }

    /**
     * The price controller calls this on each lookup to serve the in-memory price. It returns null when no
     * trade has been stored for the symbol.
     */
    public Price find(String symbol) {
        return prices.get(symbol);
    }

    /** Price, source timestamp, and feed for the latest observed trade. */
    public record Price(String symbol, BigDecimal price, Instant tradeTime, String feed) {}
}
