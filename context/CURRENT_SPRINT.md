# Current Sprint — Initial delivery focus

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

TS-001 is the initial assignment: create the repository and context, bootstrap Java 21 / Spring Boot / Maven in `services/market-data-service/`, verify build and startup, and push to GitHub. Include the updated context documentation and repository hygiene. Do not introduce infrastructure or CI in TS-001.

TS-002 introduces Docker Compose with Kafka, PostgreSQL and Redis. TS-003 verifies Spring Boot connectivity and health checks. TS-004 introduces GitHub Actions build/test validation and branch protection where supported; it does not depend on TS-002 or TS-003.

No Alpaca integration, trading logic, cloud deployment or Kubernetes in M1.

GitHub Issues and Projects are authoritative for live status, scope and acceptance criteria. This file is a milestone orientation, not a duplicate sprint board. Verify the assigned issue before implementation. Review and accept each ticket before starting another. Close M1 only after all four tickets are accepted.
