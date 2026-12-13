package com.tickerforge.marketdata.price;

import java.util.Locale;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RestController;

@RestController
class MarketPriceController {
    private final LatestTradePrices prices;

    /**
     * Spring calls this constructor while creating the HTTP controller. It provides the same price store the
     * Alpaca stream updates so requests can read the latest value.
     */
    MarketPriceController(LatestTradePrices prices) {
        this.prices = prices;
    }

    /**
     * Spring MVC calls this for a GET request to the symbol's price URL. It returns the cached trade and
     * source timestamp, or HTTP 404 if there is no stored price for that symbol.
     */
    @GetMapping("/market-data/{symbol}/price")
    ResponseEntity<LatestTradePrices.Price> latestPrice(@PathVariable String symbol) {
        LatestTradePrices.Price price = prices.find(symbol.toUpperCase(Locale.ROOT));
        return price == null ? ResponseEntity.notFound().build() : ResponseEntity.ok(price);
    }
}
