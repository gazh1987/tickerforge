# Engineering Principles

These principles guide implementation and review. They are constraints on quality, not a reason to over-engineer early milestones.

## Build incrementally

- Deliver a working vertical slice before adding breadth.
- Keep the number of running components small until there is a concrete need to split them.
- Prefer boring, well-understood technology and explicit behaviour.
- Avoid speculative abstractions and premature optimization.

## Correctness first

- Use `BigDecimal` for monetary values; define scale and rounding explicitly at domain boundaries.
- Use UTC for persisted and exchanged timestamps.
- Distinguish market/event time from ingestion/processing time.
- Treat external data as untrusted input and validate it.
- Make order submission and event handling idempotent where retries can occur.
- Define transaction boundaries explicitly.
- Enforce financial invariants in PostgreSQL as well as application code.
- Do not use Redis as the source of truth for balances, positions, or executions.

## Distributed-systems discipline

- Assume networks disconnect and dependencies become unavailable.
- Design reconnect, retry, timeout, and backpressure behaviour deliberately.
- Avoid unbounded in-memory queues.
- Expect duplicate delivery and possible out-of-order events.
- Make consumer processing safe to retry.
- Do not claim exactly-once business effects merely because a messaging feature is enabled.
- Expose health, readiness, lag, and failure signals.

## Maintainability

- Keep domain rules separate from transport, persistence, and framework details.
- Prefer clear names and small cohesive components.
- Add tests for normal behaviour, boundaries, and failure paths.
- Avoid unnecessary shared libraries; shared modules should contain stable contracts or genuinely shared primitives.
- Keep configuration external and environment-specific.

## Security and operations

- Never commit secrets or real credentials.
- Provide `.env.example` with placeholders only.
- Do not log API keys, secrets, or sensitive account data.
- Pin dependency and container versions rather than relying on floating tags.
- Document operational assumptions and local setup.
- Update documentation when agreed behaviour or architecture changes.

## Continuous integration

- GitHub Actions validates builds and tests on pushes to `main` and pull requests targeting `main`, using Java 21 and Maven dependency caching.
- Before merging into `main`, the PR branch must be up to date with `main` and pass **Market Data Maven Verify**.
- Pin GitHub Actions to full commit SHAs. Dependabot checks for action updates weekly and opens pull requests for review and CI validation.
- Keep CI independent of live Alpaca credentials. The infrastructure health check uses an isolated Compose project and verifies each dependency's outage and recovery.
- Defer deployment, image publishing and cloud automation to later work.

## Review standard

A change is ready when its acceptance criteria are met, tests have actually been run, failure behaviour has been considered, and the implementation is understandable to the next developer or coding agent.
