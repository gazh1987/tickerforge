package com.tickerforge.marketdata;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;

/** Checks that Spring can start the Market Data application context. */
@SpringBootTest
class MarketDataApplicationTest {

    /**
     * Runs during the Maven test suite to catch bean wiring and configuration failures while Spring starts the
     * test context.
     */
    @Test
    void contextLoads() {
    }
}
