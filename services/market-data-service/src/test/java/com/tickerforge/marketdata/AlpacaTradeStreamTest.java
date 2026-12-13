package com.tickerforge.marketdata;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.math.BigDecimal;
import java.net.http.WebSocket;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import tools.jackson.databind.ObjectMapper;

/** Checks subscription handling and price updates using fixture messages and a mocked WebSocket. */
@ExtendWith({MockitoExtension.class, OutputCaptureExtension.class})
class AlpacaTradeStreamTest {
    @Mock
    private WebSocket socket;
    private final ObjectMapper json = new ObjectMapper();
    private final LatestTradePrices prices = new LatestTradePrices();
    private final AlpacaTradeStream.Session session =
            new AlpacaTradeStream.Session(json, "iex", List.of("AAPL", "MSFT"), "fixture-key", "fixture-secret", prices);

    /**
     * JUnit calls this before each test so outbound WebSocket commands complete through a mock without a
     * network connection.
     */
    @BeforeEach
    void stubSends() {
        when(socket.sendText(any(), eq(true))).thenReturn(CompletableFuture.completedFuture(socket));
    }

    /**
     * Runs in the unit suite to verify the listener sends authentication before subscription and can process a
     * trade from fragmented, batched input.
     */
    @Test
    void authenticatesThenSubscribesAndReceivesABatchedTrade(CapturedOutput output) {
        session.onOpen(socket);
        session.onText(socket, "[{\"T\":\"success\",", false);
        message("\"msg\":\"connected\"}]");
        message("[{\"T\":\"success\",\"msg\":\"authenticated\"}]");
        assertThat(session.subscribed).isNotDone();

        message("""
                [{"T":"subscription","trades":["MSFT","AAPL"]},
                 {"T":"t","S":"AAPL","p":189.42,"s":25,"t":"2026-12-11T15:00:00Z"}]
                """);

        var sends = inOrder(socket);
        var auth = ArgumentCaptor.forClass(CharSequence.class);
        var subscribe = ArgumentCaptor.forClass(CharSequence.class);
        sends.verify(socket).sendText(auth.capture(), eq(true));
        sends.verify(socket).sendText(subscribe.capture(), eq(true));
        assertThat(json.readTree(auth.getValue().toString())).isEqualTo(json.readTree("""
                {"action":"auth","key":"fixture-key","secret":"fixture-secret"}
                """));
        assertThat(json.readTree(subscribe.getValue().toString())).isEqualTo(json.readTree("""
                {"action":"subscribe","trades":["AAPL","MSFT"]}
                """));
        assertThat(session.subscribed).isCompleted();
        assertThat(output).contains("First Alpaca trade received for AAPL on iex at 2026-12-11T15:00:00Z")
                .doesNotContain("fixture-key", "fixture-secret");
    }

    /**
     * Runs in the unit suite to check that REST seeds a price and that a newer live trade survives later
     * delivery of older data from either source.
     */
    @Test
    void seedsTheLatestPriceAndKeepsNewerTradesWhenMessagesArriveOutOfOrder() {
        session.loadSnapshot("""
                {"trades":{"AAPL":{"p":189.42,"t":"2026-12-11T15:00:00Z"}}}
                """);
        assertThat(prices.find("AAPL")).isEqualTo(new LatestTradePrices.Price(
                "AAPL", new BigDecimal("189.42"), Instant.parse("2026-12-11T15:00:00Z"), "iex"));
        message("[{\"T\":\"success\",\"msg\":\"connected\"},{\"T\":\"success\",\"msg\":\"authenticated\"}]");
        message("""
                [{"T":"subscription","trades":["AAPL","MSFT"]},
                 {"T":"t","S":"AAPL","p":189.55,"t":"2026-12-11T15:00:02Z"},
                 {"T":"t","S":"AAPL","p":189.10,"t":"2026-12-11T15:00:01Z"}]
                """);
        session.loadSnapshot("""
                {"trades":{"AAPL":{"p":189.35,"t":"2026-12-11T15:00:01Z"}}}
                """);
        assertThat(prices.find("AAPL")).isEqualTo(new LatestTradePrices.Price(
                "AAPL", new BigDecimal("189.55"), Instant.parse("2026-12-11T15:00:02Z"), "iex"));
    }

    /**
     * Runs in the unit suite to check that the listener closes a session when Alpaca confirms only part of the
     * watchlist.
     */
    @Test
    void rejectsAnIncompleteSubscription() {
        message("[{\"T\":\"success\",\"msg\":\"connected\"},{\"T\":\"success\",\"msg\":\"authenticated\"}]");
        message("[{\"T\":\"subscription\",\"trades\":[\"AAPL\"]}]");

        assertThatThrownBy(session.subscribed::join).hasRootCauseMessage(
                "Alpaca did not confirm every requested trade symbol");
        verify(socket).abort();
    }

    /**
     * Runs in the unit suite to check that a provider error is diagnosable without logging its response
     * payload.
     */
    @Test
    void reportsProviderErrorWithoutLoggingItsPayload(CapturedOutput output) {
        message("[{\"T\":\"success\",\"msg\":\"connected\"}]");
        message("[{\"T\":\"error\",\"code\":402,\"msg\":\"fixture-secret\"}]");

        assertThatThrownBy(session.subscribed::join).hasRootCauseMessage("Alpaca returned error code 402");
        assertThat(output).doesNotContain("fixture-secret");
        verify(socket).abort();
    }

    /**
     * Called by the tests to deliver a complete text message directly to the listener so they can exercise the
     * callback without a live socket.
     */
    private void message(String body) {
        session.onText(socket, body, true);
    }
}
