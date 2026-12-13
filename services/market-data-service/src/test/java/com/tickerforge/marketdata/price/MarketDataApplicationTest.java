package com.tickerforge.marketdata.price;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Instant;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import tools.jackson.databind.ObjectMapper;

/** Starts a local HTTP server to verify Spring wiring and the price endpoint's response contract. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = "tickerforge.alpaca.enabled=false")
class MarketDataApplicationTest {
    @LocalServerPort
    private int port;

    @Autowired
    private LatestTradePrices prices;

    @Autowired
    private ObjectMapper json;

    /**
     * Runs against the Spring HTTP server to verify the response for a lowercase symbol lookup,
     * including the provider timestamp and feed.
     */
    @Test
    void returnsStoredTradePrice() throws Exception {
        var trade = new LatestTradePrices.Price("AAPL", new BigDecimal("189.42"),
                Instant.parse("2026-12-11T15:00:00Z"), "iex");
        prices.update(trade);

        HttpResponse<String> response = getPrice("aapl");

        assertThat(response.statusCode()).isEqualTo(200);
        var body = json.readTree(response.body());
        assertThat(body.path("symbol").asString()).isEqualTo("AAPL");
        assertThat(body.path("price").decimalValue()).isEqualByComparingTo(trade.price());
        assertThat(body.path("tradeTime").asString()).isEqualTo(trade.tradeTime().toString());
        assertThat(body.path("feed").asString()).isEqualTo("iex");
    }

    /** Requests a symbol with no cached trade to verify the HTTP 404 response. */
    @Test
    void returnsNotFoundWhenThereIsNoStoredTrade() throws Exception {
        assertThat(getPrice("MSFT").statusCode()).isEqualTo(404);
    }

    /** Sends a price lookup through the test server to exercise Spring routing and serialization. */
    private HttpResponse<String> getPrice(String symbol) throws Exception {
        URI uri = URI.create("http://127.0.0.1:" + port + "/market-data/" + symbol + "/price");
        try (HttpClient client = HttpClient.newHttpClient()) {
            return client.send(HttpRequest.newBuilder(uri).GET().build(), HttpResponse.BodyHandlers.ofString());
        }
    }
}
