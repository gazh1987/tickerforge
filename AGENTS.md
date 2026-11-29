# Instructions for OpenAI Codex

You are contributing to **TickerForge**, a learning-oriented live market-data and paper-trading simulator.

## Read first

Before making changes, read:

1. `context/PROJECT_BRIEF.md`
2. `context/ARCHITECTURE.md`
3. `context/ENGINEERING_PRINCIPLES.md`
4. `context/PRODUCT_BACKLOG.md`
5. `context/CURRENT_SPRINT.md` (if present)

Use the roadmap to understand project direction. GitHub Issues are authoritative for active ticket scope, acceptance criteria and status. Tickets use `TS-XXX`; parent epics use `EP-XX`. If the assigned issue is unavailable, ask for its description rather than guessing.

The repository is a monorepo. The first independently buildable Maven service is `services/market-data-service/` (package `com.tickerforge.marketdata`). Run service-specific Maven commands from its directory using `./mvnw`. Do not introduce a root parent POM or shared modules without approval.

Work on one assigned ticket at a time. Do not silently expand a ticket or update GitHub issue status without authorization.

## Working rules

- Implement only the requested ticket or explicitly agreed follow-up.
- Explain material trade-offs before introducing a new architectural pattern, dependency, service, or infrastructure component.
- Do not change an agreed architectural decision without raising the impact and getting approval.
- Prefer the simplest design that satisfies the current requirements; do not build speculative abstractions.
- Keep changes small, readable, testable, and consistent with existing conventions.
- Use a feature branch for changes intended for `main`. Follow the merge requirements in [Engineering Principles](context/ENGINEERING_PRINCIPLES.md#continuous-integration).
- Add or update tests with behaviour changes. Do not claim tests passed unless they were run.
- Do not add credentials, tokens, private keys, or real `.env` files to version control.
- Keep secrets out of logs, exception messages, test fixtures, and documentation.
- Use UTC for timestamps and `BigDecimal` for monetary values.
- Treat PostgreSQL as the source of truth for financial state. Redis is derived, disposable state.
- Preserve event identity and source timestamps when handling market data.
- Consider retries, duplicate delivery, ordering, stale data, and failure recovery when working on asynchronous flows.
- Before completing each ticket, check whether it changes project behaviour, architecture, setup instructions, or contributor workflow. Update the relevant README, context files, or agent instructions in the same PR.

## Completion report

When a ticket is complete, report:

1. What changed.
2. Key implementation decisions.
3. Tests and commands actually run, including results.
4. Any known limitations or follow-up work.
5. Whether the ticket's acceptance criteria are met.
6. Which documentation was updated, or why no documentation changes were needed.

Do not mark issues complete based only on code generation; verify them. The architect/PM reviews acceptance before the next ticket begins.
