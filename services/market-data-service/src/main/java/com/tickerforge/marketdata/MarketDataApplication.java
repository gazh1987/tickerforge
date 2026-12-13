package com.tickerforge.marketdata;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/** Entry point for the Market Data service and its Spring Boot configuration. */
@SpringBootApplication
public class MarketDataApplication {

    /**
     * The JVM calls this entry point at launch. It passes the command-line arguments to Spring Boot so Spring
     * can build the application context and start the service.
     */
    public static void main(String[] args) {
        SpringApplication.run(MarketDataApplication.class, args);
    }
}
