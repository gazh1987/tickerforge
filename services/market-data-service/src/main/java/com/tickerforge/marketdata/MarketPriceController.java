package com.tickerforge.marketdata;

import java.util.Locale;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RestController;

@RestController
class MarketPriceController {
    private final LatestTradePrices prices;

    /** Creates a controller backed by the shared latest-price store. */
    MarketPriceController(LatestTradePrices prices) {
        this.prices = prices;
    }

    /** Returns the stored trade price and its source timestamp, or HTTP 404 before a price is available. */
    @GetMapping("/market-data/{symbol}/price")
    ResponseEntity<LatestTradePrices.Price> latestPrice(@PathVariable String symbol) {
        LatestTradePrices.Price price = prices.find(symbol.toUpperCase(Locale.ROOT));
        return price == null ? ResponseEntity.notFound().build() : ResponseEntity.ok(price);
    }
}
