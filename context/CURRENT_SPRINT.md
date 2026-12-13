# Current Sprint — Live Market Data

## M2 — Live Market Data

Parent epic: EP-02 — Market Data Ingestion.

Project: TickerForge Engineering.

Milestone: [M2 — Live Market Data](https://github.com/gazh1987/tickerforge/milestone/2).

Stream trade and quote updates from a small Alpaca watchlist, normalize them, and verify the flow by reading the published events back from Kafka.

| Ticket | Focus | Depends on |
|---|---|---|
| [TS-005](https://github.com/gazh1987/tickerforge/issues/13) | Publish and verify a sample trade in Kafka | M1 foundation |
| [TS-006](https://github.com/gazh1987/tickerforge/issues/14) | Connect to Alpaca and subscribe to live trades | M1 foundation |
| [TS-007](https://github.com/gazh1987/tickerforge/issues/15) | Normalize and publish live trades to Kafka | TS-005 and TS-006 |
| [TS-008](https://github.com/gazh1987/tickerforge/issues/16) | Publish live quotes and restore subscriptions after reconnect | TS-007 |

TS-005 establishes the Kafka publishing path with a synthetic AAPL trade keyed by symbol and a repeatable read-back test. TS-006 covers live Alpaca connectivity. The local price lookup uses Alpaca REST for the initial trade and newer WebSocket trades for updates. TS-007 connects live trades to the Kafka publishing path.

Redis and PostgreSQL remain part of local infrastructure and health checks. Writing market state and history to them belongs to EP-03. Paper trading belongs to EP-04. TickerForge never places real trades.

GitHub Issues and Projects are authoritative for live status, scope, and acceptance criteria. Verify the assigned issue before implementation and review each ticket before starting another.
