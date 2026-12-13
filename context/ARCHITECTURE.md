# Architecture

## Current approach

Use a **modular, event-driven architecture**, introduced incrementally. Keep the early implementation small and locally runnable. Separate responsibilities in code before introducing independently deployed services where that separation provides real value.

Do not create every planned service in the first milestone.

## Repository and build structure

- Use a monorepo with independently buildable services under `services/`.
- The first service is `services/market-data-service/`, with its own Maven POM, source tree and Maven Wrapper.
- Java package: `com.tickerforge.marketdata`; Maven group: `com.tickerforge`; artifact: `market-data-service`.
- The Spring Boot entry point stays in the root Java package. Its `alpaca`, `kafka`, and `price` subpackages contain provider connectivity, Kafka publishing and health, and latest-price storage and HTTP lookups, respectively. Tests mirror those packages.
- Keep context and agent instructions at repository level.
- The root `compose.yaml` defines the local infrastructure.
- Do not introduce a root Maven parent POM or shared Java libraries until justified.
- Future trading, portfolio, frontend and infrastructure directories are illustrative; their boundaries are not yet committed.
- The GitHub Actions workflow in `.github/workflows/ci.yml` builds and tests the market data service using its Maven Wrapper. Deployment automation is deferred.

## Logical data flow

```text
Alpaca market-data WebSocket
             |
             v
     Market data ingestion
  connection / auth / subscribe
  validation / normalization
             |
             v
           Kafka
   trades and quotes topics
     key = instrument symbol
             |
             v
      Market state consumer
          /       \
         v         v
      Redis     PostgreSQL
   latest state  historical data

       Trading API / execution
                  |
                  v
             PostgreSQL
       orders / fills / cash /
          positions / ledger
                  |
                  v
        REST and WebSocket API
```

This is a logical view, not a requirement to deploy each box as a separate process immediately.

## Responsibility boundaries

### Market data ingestion

- Connect to Alpaca's market-data WebSocket.
- Authenticate and subscribe to configured symbols and channels.
- Validate and normalize trade and quote messages.
- Preserve provider timestamps, local ingestion timestamps, symbol, feed, and event identity where available.
- Publish normalized events to Kafka.
- Handle disconnects, reconnects, resubscription, and bounded buffering/backpressure.

### Market state

- Consume normalized Kafka events.
- Maintain latest trade/quote state in Redis.
- Persist historical events in PostgreSQL in batches where appropriate.
- Account for duplicate and out-of-order events.
- Expose freshness and processing-lag signals.

### Paper trading

- Validate simulated orders and account constraints.
- Apply explicit execution and price-freshness rules.
- Manage order lifecycle, fills, cash, positions, and portfolio valuation.
- Persist financial state transactionally in PostgreSQL.
- Make order submission idempotent.

### API

- Expose market snapshots and paper-trading operations.
- Provide portfolio/order updates over WebSocket when introduced.
- Keep transport concerns separate from trading-domain rules.

## Data ownership and consistency

- PostgreSQL is the source of truth for orders, executions/fills, cash balances, positions, and other financial records.
- Redis contains derived market state and may be rebuilt from the event stream.
- Kafka transports events; it is not the financial system of record.
- Do not assume a database transaction and Kafka publish are atomic. Use an outbox or another explicitly designed reliability pattern if/when cross-system publication requires it.
- Financial updates must be protected by database transactions, constraints, idempotency, and appropriate locking. A Redis distributed lock is not a substitute for database correctness.

## Event design

- Key market events by instrument symbol to preserve per-symbol order within a Kafka partition.
- Include a stable event identifier where available, event type, symbol, source, feed, market timestamp, and ingestion timestamp.
- Version event contracts deliberately.
- Treat provider delivery as potentially duplicated or out of order.
- Never assume ordering across different Kafka partitions.

## Initial deployment shape

- Application code runs locally in the JVM during early development.
- Docker Compose runs one Apache Kafka broker in KRaft mode alongside PostgreSQL and Redis for local development (TS-002). See the [roadmap](PRODUCT_BACKLOG.md#kafka-failover) for the later failover exercise.
- The market data service connects to the three dependencies using environment-configurable addresses. Actuator exposes their connection health on `/actuator/health` (TS-003).
- The opt-in Alpaca client confirms its WebSocket subscription and loads the latest trades over REST using the same feed. Newer WebSocket trades update the process-local price store by source timestamp. `GET /market-data/{symbol}/price` reads that store. EP-03 moves latest-price state to Redis, maintained by a Kafka consumer.
- Containerize application services when useful for integration testing and deployment practice.
- Kubernetes and AWS are later delivery goals, not prerequisites for the first working pipeline.

## Open decisions

The following should be decided when the relevant work is scheduled, not guessed in advance:

- Exact topic names, partition counts, replication settings, and retention.
- Event serialization format and schema evolution mechanism.
- PostgreSQL access approach (JDBC, Spring Data JDBC, or JPA) based on use cases.
- Alpaca feed, subscriptions, entitlement constraints, and reconnect policy.
- Detailed paper fill model, quote freshness thresholds, market-hours behaviour, and handling of halts.
