# Project Brief

## What we are building

TickerForge is a hands-on engineering playground: a real-time US equity market-data pipeline and paper-trading simulator built with Java and Spring Boot.

The purpose is to practise modern distributed-systems and cloud-native engineering using a deliberately bounded trading domain. The project is not intended to become a complex financial product.

## Core outcomes

1. Ingest live US equity trade and quote data from Alpaca over WebSocket.
2. Normalize incoming messages into versioned internal event contracts.
3. Stream events through Apache Kafka, keyed by instrument symbol.
4. Maintain low-latency, derived market state in Redis.
5. Persist historical market events and paper-trading records in PostgreSQL.
6. Provide APIs for simulated orders, balances, positions, and portfolio updates.
7. Add replay, load testing, observability, and cloud deployment capabilities incrementally.

## Non-goals and boundaries

- No real-money trading.
- No real brokerage order submission.
- No claim that a simulated fill reproduces an exchange or broker execution.
- No premature Kubernetes or AWS deployment before the local system is working.
- No unnecessary microservices or infrastructure added solely for technology coverage.

## Initial market scope

US equities using Alpaca market-data APIs. Start with a small configurable watchlist (for example AAPL, MSFT, NVDA, and SPY).

The selected Alpaca feed depends on account entitlements. Feed identity must be configurable and retained in event metadata. IEX and SIP are not interchangeable; do not describe an IEX feed as consolidated US market data.

## Learning objectives

Build practical understanding of Java/Spring Boot, Kafka, PostgreSQL, Redis, event-driven design, transactional correctness, Docker, testing, observability, CI/CD, Terraform, AWS, and Kubernetes.
