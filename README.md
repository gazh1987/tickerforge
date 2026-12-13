# TickerForge

**A live-market-data and paper-trading engineering playground.**

TickerForge is a Java/Spring Boot project for learning and demonstrating event-driven systems, reliable market-data ingestion, transactional paper trading, and cloud-native infrastructure.

The Market Data service can subscribe to US equity trades from Alpaca and serve the latest price for symbols on its watchlist. The roadmap adds live trade publishing through Kafka, shared market state in Redis, and paper-trading records in PostgreSQL.

> TickerForge is a simulation only. It does not place real brokerage orders or handle real money.

## Project status

**M1 — Foundation** is complete. The current milestone is [**M2 — Live Market Data**](https://github.com/gazh1987/tickerforge/milestone/2), which focuses on streaming Alpaca trades and quotes into Kafka. GitHub Issues are the source of truth for ticket scope and status.

See [`context/PRODUCT_BACKLOG.md`](context/PRODUCT_BACKLOG.md) for the roadmap and [`context/CURRENT_SPRINT.md`](context/CURRENT_SPRINT.md) for the current delivery focus.

## Repository layout

```text
tickerforge/
├── .github/workflows/
├── context/
├── compose.yaml
├── services/
│   └── market-data-service/  # Java 21 / Spring Boot / Maven
├── AGENTS.md
└── README.md
```

The repository is a monorepo with independently buildable services. The root `compose.yaml` defines the local infrastructure.

## Technology direction

- Java 21
- Spring Boot
- Maven
- GitHub Actions for CI
- Docker Compose for local infrastructure
- Alpaca market-data WebSocket
- Apache Kafka
- PostgreSQL
- Redis
- JUnit 5 and Testcontainers
- OpenTelemetry, Prometheus, and Grafana (later phases)
- AWS and Terraform (later phases)
- Kubernetes (later phase; not a Day 1 dependency)

Exact dependency and runtime versions should be pinned in the build and infrastructure files when introduced.

## Repository context for contributors and coding agents

Before making changes, read the root [`AGENTS.md`](AGENTS.md) and the relevant files in [`context/`](context/).

The context directory is the maintained project brief: it records current intent, architecture direction, engineering principles, and delivery priorities. Important architectural changes should be recorded there and, when warranted, as an Architecture Decision Record.

## Local development

Install JDK 21 and confirm `java -version` reports version 21. The Maven Wrapper downloads the pinned Maven version on its first run.

### Local infrastructure

On macOS, open Docker Desktop from Applications or run `open -a Docker` in a terminal. Keep Docker Desktop running in the background. Run `docker info` and wait until it shows the Server section before continuing.

On first use, choose a password for local PostgreSQL before creating `.env`. From the repository root, create the file with `nano .env` and add a line beginning with `POSTGRES_PASSWORD=`, followed by your chosen password. The file is read by both Compose and the shell, so use letters and digits for straightforward quoting.

Save `.env` before starting Compose. Git ignores `.env`, and `.env.example` is the shared template. If you already have a local database and want to change its password, follow the [PostgreSQL troubleshooting steps](#troubleshoot-postgresql-authentication).

Start the stack and check container health:

```sh
docker compose up -d
docker compose ps
```

Wait for Kafka, PostgreSQL, and Redis to report `healthy`. Connect from the development machine using these addresses:

| Service | Local address |
| --- | --- |
| Kafka | `127.0.0.1:9092` |
| PostgreSQL | `127.0.0.1:5432` with database and user `tickerforge` and the password from `.env` |
| Redis | `127.0.0.1:6379` |

Stop and remove the containers with `docker compose down`. The named volumes retain data across restarts and container recreation. Running `docker compose down -v` intentionally deletes all three local volumes.

### Market data service

Once Kafka, PostgreSQL, and Redis are healthy, export the local PostgreSQL password from the repository root, then build and run the app in the local JVM:

```sh
set -a
. ./.env
set +a
cd services/market-data-service
./mvnw clean verify
java -jar target/market-data-service-0.0.1-SNAPSHOT.jar
```

From a second terminal, check the app's connection to each dependency:

```sh
curl -i http://127.0.0.1:8080/actuator/health
```

Look for HTTP `200` and `UP` for `kafka`, `db` (PostgreSQL), and `redis`. If a dependency is unavailable, the endpoint returns HTTP `503` and marks the affected component `DOWN`. Stop the app with Ctrl+C.

The defaults point to the local Compose ports. To run against different services, set these environment variables before starting the app:

| Variable | Default |
| --- | --- |
| `SPRING_KAFKA_BOOTSTRAP_SERVERS` | `127.0.0.1:9092` |
| `SPRING_DATASOURCE_URL` | `jdbc:postgresql://127.0.0.1:5432/tickerforge` |
| `SPRING_DATASOURCE_USERNAME` | `tickerforge` |
| `POSTGRES_PASSWORD` | Set in local `.env` |
| `SPRING_DATA_REDIS_HOST` | `127.0.0.1` |
| `SPRING_DATA_REDIS_PORT` | `6379` |

The Maven tests run without the local containers or database credentials.

#### Troubleshoot PostgreSQL authentication

If `db` reports `DOWN` while the PostgreSQL container is healthy, restart the Market Data service using the commands above so Java inherits `POSTGRES_PASSWORD` from `.env`.

If the service logs still report `password authentication failed` for `tickerforge`, the database role may have a different password. The PostgreSQL image reads `POSTGRES_PASSWORD` when it initializes an empty data volume. Changing `.env` and restarting Compose leaves the existing role password in place.

From the repository root, update the role password in place to preserve your local data:

```sh
docker compose exec postgres psql -U tickerforge -d tickerforge -c '\password tickerforge'
```

At both prompts, enter the password from `.env`. Then restart the Market Data service using the commands above and check that `/actuator/health` returns HTTP `200` with `db` reporting `UP`.

#### Publish and verify a sample trade

With local Kafka healthy, run this from `services/market-data-service`:

```sh
./mvnw -Dtest=SampleTradeKafkaTest -DsampleTrade=true test
```

The check publishes one synthetic AAPL trade to the dedicated `market-data.trades.test.v1` topic using `AAPL` as its key. It reads the same Kafka record back and verifies the key, schema version, symbol, price, quantity, and both UTC timestamps. The publisher's default topic for application use is `market-data.trades.v1`. The test overrides it for each run.

#### Receive trades from Alpaca

Create an Alpaca Paper Only account and generate a paper API key and secret in the dashboard.
Add `ALPACA_API_KEY` and `ALPACA_API_SECRET` to the ignored root `.env`.
The stream is opt-in. Use the same startup steps above, with these variables on the Java command:

```sh
ALPACA_ENABLED=true ALPACA_FEED=iex ALPACA_SYMBOLS=AAPL \
  java -jar target/market-data-service-0.0.1-SNAPSHOT.jar
```

Set `ALPACA_SYMBOLS` to a comma-separated watchlist. Choose a feed your account can access.
Look for the subscription confirmation and the first trade's symbol and UTC timestamp in the logs.
For an off-hours smoke test, use `ALPACA_FEED=test ALPACA_SYMBOLS=FAKEPACA`.
To verify live receipt, use IEX and a US stock during an active trading session.

If authentication or subscription fails at startup, the enabled service exits with an error.
If an established connection closes, restart the service to reconnect. Automatic reconnect
and resubscription are part of TS-008. Normalizing and publishing live trades to Kafka is part of TS-007.

#### Check the latest trade price

With Alpaca enabled and `AAPL` on your watchlist:

```sh
curl -i http://127.0.0.1:8080/market-data/AAPL/price
```

1. Spring Boot starts the local HTTP server and registers the price and health endpoints.
2. The service opens an Alpaca WebSocket, authenticates, and waits for confirmation of its watchlist subscription.
3. The service fetches the latest trades over REST from the same feed to populate the in-memory price store. Subscribing first lets the service receive trades while REST is in flight.
4. The service compares source timestamps so an older trade or REST result cannot overwrite a newer price.
5. The price endpoint reads the in-memory store and returns the symbol, price, Alpaca trade timestamp (`tradeTime`), and feed. Opening the URL does not make another call to Alpaca.

Compare `tradeTime` with the current time to see how fresh the price is, especially outside trading hours.

Prices are local to the service process and are rebuilt at startup. In EP-03, a Kafka
consumer will maintain the latest prices in Redis so service instances can share them.

The endpoint returns HTTP 404 when no price is available for that symbol. If the startup
REST lookup fails, incoming WebSocket trades can still provide prices. The Alpaca test feed
gets its prices from WebSocket test trades.

## Continuous integration

GitHub Actions runs `./mvnw --batch-mode --no-transfer-progress clean verify` for the market data service on pushes to `main` and pull requests targeting `main`. The workflow uses Java 21 and caches Maven dependencies.

CI also runs `python3 scripts/verify-infrastructure-health.py` from the repository root after building the JAR. The check starts a temporary Compose project, verifies the health endpoint during a separate outage and recovery for each dependency, then removes the test containers and volumes. To run it locally, build the JAR first and run `docker compose down` to free the standard infrastructure ports. Your development volumes are retained.

Dependabot checks GitHub Actions versions weekly and opens pull requests for available updates.

## Working agreement

Work from the assigned GitHub issue in TickerForge Engineering. Implement one ticket at a time, satisfy its acceptance criteria, add or update tests, and document meaningful changes. Prefer small, reviewable commits.
