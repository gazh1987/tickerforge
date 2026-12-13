package com.tickerforge.marketdata;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/** Entry point for the Market Data service and its Spring Boot configuration. */
@SpringBootApplication
public class MarketDataApplication {

    /** Starts Spring Boot with the supplied command-line arguments. */
    public static void main(String[] args) {
        SpringApplication.run(MarketDataApplication.class, args);
    }
}
