package com.tickerforge.marketdata;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.WebSocket;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.ObjectReader;

/** Connects to Alpaca at startup and keeps the configured watchlist's latest trade prices current. */
@Component
@ConditionalOnProperty(name = "tickerforge.alpaca.enabled", havingValue = "true")
class AlpacaTradeStream implements ApplicationRunner, AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(AlpacaTradeStream.class);
    private static final Duration TIMEOUT = Duration.ofSeconds(10);

    private final HttpClient http = HttpClient.newHttpClient();
    private final URI endpoint;
    private final String feed;
    private final Session session;
    private WebSocket socket;

    /** Validates feed settings and prepares an Alpaca session. */
    AlpacaTradeStream(ObjectMapper json, LatestTradePrices prices,
                      @Value("${tickerforge.alpaca.feed}") String feed,
                      @Value("${tickerforge.alpaca.symbols}") String watchlist,
                      @Value("${tickerforge.alpaca.api-key}") String key,
                      @Value("${tickerforge.alpaca.api-secret}") String secret) {
        if (!Set.of("iex", "sip", "delayed_sip", "test").contains(feed)) {
            throw new IllegalArgumentException("Alpaca feed must be iex, sip, delayed_sip, or test");
        }
        List<String> symbols = Arrays.stream(watchlist.split(",", -1))
                .map(String::strip)
                .map(symbol -> symbol.toUpperCase(Locale.ROOT))
                .distinct()
                .toList();
        if (symbols.stream().anyMatch(symbol -> !symbol.matches("[A-Z0-9][A-Z0-9.-]*"))) {
            throw new IllegalArgumentException("Provide a comma-separated list of Alpaca stock symbols");
        }
        if (key.isBlank() || secret.isBlank()) {
            throw new IllegalArgumentException("Set ALPACA_API_KEY and ALPACA_API_SECRET");
        }
        this.feed = feed;
        endpoint = URI.create("wss://stream.data.alpaca.markets/v2/" + feed);
        session = new Session(json, feed, symbols, key, secret, prices);
    }

    /** Connects, confirms the trade subscription, and loads initial stock prices. */
    @Override
    public void run(ApplicationArguments args) throws InterruptedException {
        CompletableFuture<WebSocket> connecting = http.newWebSocketBuilder()
                .connectTimeout(TIMEOUT)
                .buildAsync(endpoint, session);
        try {
            socket = connecting.get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
            session.subscribed.get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
        } catch (ExecutionException failure) {
            if (failure.getCause() instanceof StreamFailure streamFailure) {
                throw streamFailure;
            }
            throw new StreamFailure("Could not connect to Alpaca feed " + feed);
        } catch (TimeoutException failure) {
            throw new StreamFailure("Timed out connecting or confirming the Alpaca trade subscription");
        } finally {
            if (!session.subscribed.isDone() || session.subscribed.isCompletedExceptionally()) {
                connecting.whenComplete((connection, failure) -> {
                    if (connection != null) {
                        connection.abort();
                    }
                });
            }
        }
        // Subscribe first so trades arriving during the REST lookup can update the store.
        // Merge by trade timestamp so the REST response cannot overwrite a newer trade.
        if (!feed.equals("test")) {
            loadLatestTrades();
        }
    }

    /** Fetches a REST snapshot for the watchlist and logs a warning if it fails. */
    private void loadLatestTrades() throws InterruptedException {
        URI uri = URI.create("https://data.alpaca.markets/v2/stocks/trades/latest?feed=" + feed
                + "&symbols=" + String.join(",", session.symbols));
        try {
            HttpRequest request = HttpRequest.newBuilder(uri)
                    .timeout(TIMEOUT)
                    .header("APCA-API-KEY-ID", session.key)
                    .header("APCA-API-SECRET-KEY", session.secret)
                    .GET()
                    .build();
            HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() != 200) {
                log.warn("Alpaca latest trades lookup returned HTTP {}", response.statusCode());
                return;
            }
            session.loadSnapshot(response.body());
        } catch (IOException | RuntimeException failure) {
            log.warn("Could not load latest trades from Alpaca");
        }
    }

    /** Aborts the WebSocket and shuts down the HTTP client. */
    @Override
    public void close() {
        if (socket != null) {
            socket.abort();
        }
        http.shutdownNow();
    }

    /** Handles Alpaca's connect, authenticate, and subscribe acknowledgements in order. */
    static final class Session implements WebSocket.Listener {
        private static final int MAX_MESSAGE_CHARS = 1_048_576;
        private final ObjectMapper json;
        private final ObjectReader messages;
        private final LatestTradePrices prices;
        private final String feed;
        private final List<String> symbols;
        private final String key;
        private final String secret;
        private final StringBuilder fragments = new StringBuilder();
        final CompletableFuture<Void> subscribed = new CompletableFuture<>();
        private boolean authenticationSent;
        private boolean subscriptionSent;
        private boolean firstTradeReceived;

        /** Creates a listener using the configured watchlist, credentials, and price store. */
        Session(ObjectMapper json, String feed, List<String> symbols, String key, String secret,
                LatestTradePrices prices) {
            this.json = json;
            this.messages = json.reader().with(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);
            this.prices = prices;
            this.feed = feed;
            this.symbols = symbols;
            this.key = key;
            this.secret = secret;
        }

        /** Applies the REST snapshot for symbols on the watchlist. */
        void loadSnapshot(String body) {
            JsonNode trades = messages.readTree(body).path("trades");
            for (String symbol : symbols) {
                JsonNode trade = trades.path(symbol);
                if (!trade.isMissingNode() && !trade.isNull()) {
                    recordTrade(symbol, trade);
                }
            }
        }

        /** Validates the price, updates the price store, and returns the trade timestamp. */
        private Instant recordTrade(String symbol, JsonNode trade) {
            JsonNode price = trade.path("p");
            if (!price.isNumber() || price.decimalValue().signum() <= 0) {
                throw new IllegalArgumentException("Expected a positive Alpaca trade price");
            }
            Instant eventTime = Instant.parse(trade.path("t").asString());
            prices.update(new LatestTradePrices.Price(symbol, price.decimalValue(), eventTime, feed));
            return eventTime;
        }

        /** Requests the first WebSocket callback. */
        @Override
        public void onOpen(WebSocket connection) {
            connection.request(1);
        }

        /**
         * Called by the WebSocket client when Alpaca sends a trade or other text message.
         * Assembles any fragments, then processes the complete batch and updates the latest prices.
         */
        @Override
        public CompletableFuture<Void> onText(WebSocket connection, CharSequence data, boolean last) {
            try {
                // A WebSocket text message may arrive in fragments and contain several Alpaca events.
                if (data.length() > MAX_MESSAGE_CHARS - fragments.length()) {
                    throw new StreamFailure("Alpaca WebSocket message exceeded the size limit");
                }
                fragments.append(data);
                if (last) {
                    JsonNode batch = messages.readTree(fragments.toString());
                    fragments.setLength(0);
                    if (batch == null || !batch.isArray()) {
                        throw new StreamFailure("Expected an Alpaca message array");
                    }
                    for (JsonNode message : batch) {
                        handle(connection, message);
                    }
                }
                connection.request(1);
            } catch (StreamFailure failure) {
                fail(connection, failure.getMessage());
            } catch (RuntimeException failure) {
                fail(connection, "Could not process an Alpaca WebSocket message");
            }
            return CompletableFuture.completedFuture(null);
        }

        /** Processes authentication, subscription, trade, and error messages from Alpaca. */
        private void handle(WebSocket connection, JsonNode message) {
            switch (message.path("T").asString()) {
                case "success" -> {
                    String status = message.path("msg").asString();
                    if (status.equals("connected") && !authenticationSent) {
                        authenticationSent = true;
                        send(connection, Map.of("action", "auth", "key", key, "secret", secret));
                    } else if (status.equals("authenticated") && authenticationSent && !subscriptionSent) {
                        subscriptionSent = true;
                        send(connection, Map.of("action", "subscribe", "trades", symbols));
                    }
                }
                case "subscription" -> {
                    Set<String> confirmed = new HashSet<>();
                    message.path("trades").forEach(symbol -> confirmed.add(symbol.asString()));
                    if (!subscriptionSent || !confirmed.containsAll(symbols)) {
                        throw new StreamFailure("Alpaca did not confirm every requested trade symbol");
                    }
                    if (subscribed.complete(null)) {
                        log.info("Alpaca trade subscription confirmed for {} on {}", symbols, feed);
                    }
                }
                // TS-007 will normalize and publish live trades to Kafka, which will feed
                // the shared latest-price store in EP-03.
                case "t" -> {
                    String symbol = message.path("S").asString();
                    if (subscribed.isDone() && !subscribed.isCompletedExceptionally()
                            && symbols.contains(symbol)) {
                        Instant eventTime = recordTrade(symbol, message);
                        if (!firstTradeReceived) {
                            firstTradeReceived = true;
                            log.info("First Alpaca trade received for {} on {} at {}", symbol, feed, eventTime);
                        }
                    }
                }
                case "error" -> throw new StreamFailure("Alpaca returned error code " + message.path("code").asInt());
                default -> { }
            }
        }

        /** Sends a JSON command and aborts the connection if the send fails. */
        private void send(WebSocket connection, Map<String, ?> message) {
            connection.sendText(json.writeValueAsString(message), true).whenComplete((sent, failure) -> {
                if (failure != null) {
                    fail(connection, "Could not send an Alpaca WebSocket message");
                }
            });
        }

        /** Reports the WebSocket close status and completes the close callback. */
        @Override
        public CompletableFuture<Void> onClose(WebSocket connection, int statusCode, String reason) {
            disconnected("Alpaca WebSocket closed with status " + statusCode);
            return CompletableFuture.completedFuture(null);
        }

        /** Reports a transport error without exposing underlying connection details. */
        @Override
        public void onError(WebSocket connection, Throwable error) {
            fail(connection, "Alpaca WebSocket connection failed");
        }

        /** Reports the failure and aborts the WebSocket. */
        private void fail(WebSocket connection, String reason) {
            disconnected(reason);
            connection.abort();
        }

        /** Fails a pending subscription or logs a disconnect after confirmation. */
        private void disconnected(String reason) {
            // Restart the service to recover an established connection until TS-008
            // adds automatic reconnect and resubscription.
            if (!subscribed.completeExceptionally(new StreamFailure(reason))) {
                log.warn("{}", reason);
            }
        }
    }

    private static final class StreamFailure extends RuntimeException {
        /** Creates a stream failure with a message suitable for logging. */
        StreamFailure(String message) {
            super(message);
        }
    }
}
