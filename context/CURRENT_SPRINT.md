# Current Sprint — Foundation

## M1 — Foundation

Parent epic: EP-01 — Engineering Foundation.
Project: TickerForge Engineering.

Goal: Establish the repository, runnable market data service, reproducible local infrastructure, verified connectivity and basic CI.

| Ticket | Title | Dependency |
|---|---|---|
| TS-001 | Project setup | None |
| TS-002 | Local infrastructure | TS-001 |
| TS-003 | Infrastructure connectivity | TS-002 |
| TS-004 | Continuous integration | TS-001 |

The Java 21 Spring Boot service and its Maven Wrapper are in place under `services/market-data-service/` (TS-001). GitHub Actions validates the service build and tests, and the required CI check protects `main` (TS-004).

The local Docker Compose stack provides Kafka, PostgreSQL, and Redis (TS-002). Spring Boot connects to those services and reports each connection's health through Actuator (TS-003).

No Alpaca integration, trading logic, cloud deployment or Kubernetes in M1.

GitHub Issues and Projects are authoritative for live status, scope and acceptance criteria. This file is a milestone orientation, not a duplicate sprint board. Verify the assigned issue before implementation. Review and accept each ticket before starting another. Close M1 only after all four tickets are accepted.
