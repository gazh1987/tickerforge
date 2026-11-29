# Product Backlog — Roadmap

GitHub Issues are the authoritative work backlog. The GitHub Project **TickerForge Engineering** tracks delivery. This document records durable roadmap direction, not live ticket status or duplicate acceptance criteria.

The architect/PM owns prioritisation, architecture and acceptance; the developer owns implementation and raises design questions early. Work on one ticket at a time.

## Epics

| Epic | Objective |
|---|---|
| EP-01 — Engineering Foundation | Repository, application bootstrap, local infrastructure and basic CI |
| EP-02 — Market Data Ingestion | First Kafka event, Alpaca connectivity, normalization and publishing |
| EP-03 — Market Data Processing | Latest state in Redis and historical data in PostgreSQL |
| EP-04 — Paper Trading Engine | Accounts, orders, simulated fills and transactional financial state |
| EP-05 — Client Experience | APIs, dashboard and live portfolio updates |
| EP-06 — Reliability & Observability | Replay, resilience, performance and monitoring |
| EP-07 — Cloud & DevOps | Delivery automation, AWS, infrastructure as code and Kubernetes |

## Milestones

| Milestone | Outcome |
|---|---|
| M1 — Foundation | Working local engineering environment and automated build/test validation |
| M2 — Live Market Data | Live stock data flowing through Kafka |
| M3 — Market State | Queryable live and historical market data |
| M4 — Paper Trading MVP | Working simulated trading system |
| M5 — Cloud Deployment | Cloud-hosted, observable system |

Future milestones and epic boundaries may be refined as work progresses.

## Kafka failover

TS-002 uses one Kafka broker for day-to-day local development. Under EP-06, add a separate exercise with three Kafka nodes that each act as a broker and controller. Stop the broker leading a test partition and verify that another broker takes over and producers and consumers resume.

## Market-wide scanner

Start with a small configurable watchlist under EP-02. Under EP-06, replay recorded market events at increasing rates and measure throughput, processing lag, and how quickly the dashboard catches up after bursts or interruptions. Use those results to expand toward tracking every US equity symbol available on the selected Alpaca feed, subject to feed coverage and subscription limits.

## GitHub conventions

- Ticket titles: `TS-XXX — Title`; epic titles: `EP-XX — Title`. These identifiers are separate from GitHub issue numbers.
- Associate tickets with parent epic issues, the project and relevant milestone.
- Each ticket includes Goal, Tasks and Done when, plus GitHub metadata.
- Project statuses: Backlog, Ready, In Progress, In Review, Done.
- Project fields: Priority (P0–P3), Effort (XS/S/M/L/XL), Sprint (iteration), Status.
- Priority: P0 blocks the foundation or current critical slice; P1 is required for the first useful market-data pipeline; P2 is subsequent capability or hardening; P3 is lower-priority optional work.
- Issue type labels: `epic`, `task`, `bug`, `enhancement`, `documentation`.
- Engineering area labels: `backend`, `frontend`, `infrastructure`, `architecture`, `devops`, `testing`.
- Introduce new labels deliberately. Track status, assignments and acceptance criteria in GitHub, not here.

Do not assign identifiers to future tickets until they are refined. Add work when it supports a project outcome or resolves a demonstrated need.
