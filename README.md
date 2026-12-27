# FeatureStore

Fault-tolerant real-time feature storage and serving system for anomaly detection in
payment transaction streams.

Diploma project — European Humanities University, Software Development Center.
Author: Viacheslav Voiteshonok. Supervisor: Andrii Kostromytskyi.

## What it does

The system ingests a continuous stream of payment transactions, computes sliding-window
features per card and per merchant (counts, sums, decline rates, geo-velocity), serves
them with millisecond latency to an anomaly-detection consumer, and raises alerts on a
dashboard — while tolerating failures of the broker, the stores, and the services
themselves.

## Architecture

```mermaid
flowchart LR
    SIM[Simulator] -->|"HTTP POST /v1/events"| ING[ingestion]
    ING -->|"topic: transactions.raw"| K[(Kafka)]
    K --> FEAT[features]
    FEAT <-->|"windows"| R[(Redis\nonline store)]
    FEAT -->|"topic: features.updates"| K
    FEAT -->|"offline copy"| CH[(ClickHouse\noffline store)]
    K --> DET[detection]
    DET -->|"alerts, rules"| PG[(PostgreSQL)]
    ING -->|"idempotency keys"| PG
    GW[gateway] -->|"REST + timeouts/retries"| FEAT
    GW --> DET
    DASH[dashboard] --> GW
```

- **ingestion** — accepts payment events over HTTP, tokenizes PANs (HMAC, ADR-009),
  deduplicates by `event_id` (Postgres-backed idempotency store, ADR-003), publishes
  to Kafka. Degrades to `503 + Retry-After` when Kafka is down (ADR-006).
- **features** — consumes `transactions.raw`, maintains sliding windows in Redis
  (ADR-002), serves feature vectors over REST, publishes `features.updates`, writes
  the offline copy to ClickHouse (ADR-001, ADR-004).
- **detection** — consumes feature updates, evaluates alert rules stored in Postgres,
  persists alerts.
- **gateway** — single entry point: routing, authentication, rate limiting (ADR-008).
- **simulator** — reproducible load generator (seeded, Luhn-valid PANs, geo profiles).

Service boundaries, contracts and the full deployment diagram: see
[docs/architecture.md](docs/architecture.md). Design decisions: [docs/adr/](docs/adr/).

## Status

| Component | State |
| --- | --- |
| ingestion | done — API, idempotency, Kafka publisher, PAN tokenization, tests |
| simulator | done |
| libs/schemas (contracts) | done — event, snapshot and catalog contracts, contract tests |
| infra (compose, Kafka, Postgres, Redis, ClickHouse) | done |
| features | done — worker (Redis windows, watermarks, snapshots), offline-writer (ClickHouse batches, ADR-018), api (serving, ADR-013 freshness); two images, three processes (ADR-007) |
| detection | done — rule evaluation over snapshots, alert lifecycle API, audit via DB trigger |
| gateway | done — routing, dual auth (X-API-Key for scoring, fs_session for operators, ADR-020), rate limiting, timeouts/retries, request ids |
| PostgreSQL OLTP (schemas, roles, seed) | done — infra/postgres, docs/db |
| e2e | done — stages 2–5 and 7 (ingest, features, offline outage, Redis fallback, system stream), OpenAPI contract, Playwright (tests/e2e, dashboard/e2e) |
| dashboard | done — operator SPA on :8081: login, live overview, alerts, feature lookup |

## Quickstart

Requirements: Docker + Docker Compose, `uv`, Python 3.12.

```bash
make secret        # generate local HMAC and JWT secrets (never committed)
make up            # kafka, postgres, redis, clickhouse, topics, ingestion, gateway, dashboard
make ps            # check health
# operator UI: http://localhost:8081 — /api/ proxied to gateway
make baseline-up   # SQL measurement stand on :8003 (ADR-015); not a service, not started by make up
# send traffic:
docker compose -f infra/docker-compose.yml --profile sim up simulator
# demo with anomaly scenarios (card bursts + bad merchants) at 50 TPS:
make demo
# one-shot card burst (fires card_velocity_burst for video/demo):
docker compose -f infra/docker-compose.yml --profile sim run --rm simulator \
  burst --card-index 0 --count 12 --seed 42 --url http://ingestion:8000
# fill a few minutes of history through ingestion:
make backfill      # 3m at 200 TPS, about 5 minutes wall time; override BACKFILL, TPS, SEND_RATE, SEED
# direct Kafka seed (bypasses HTTP; used for K5 / large parity stands):
make seed-log      # default 100k / 1h; K5 uses EVENTS=1000000 HOURS=23
# online store rebuild from Kafka (ADR-024):
make rebuild
# measurement packs (see experiments/README.md):
make exp-parity              # K4 online vs ClickHouse FINAL
make exp-rebuild             # K5 rebuild timing + post-parity
make exp-restart TARGET=both # NFR-5 kill -9 writers under load
make exp-final               # diploma KPI table + charts
# preddefense demo: docs/guides/demo.md
make demo-check && make demo
```

`make backfill` runs the simulator image once. It does not start with the `sim` profile, so a live simulator and a warmup are not launched together. The default is 3 minutes of history at 200 TPS: 36,000 primary events, plus duplicates and retries. At the measured ingestion rate of about 130 posts per second that finishes in about 5 minutes. `--send-rate` stays a ceiling of 2,000/s; the JSON line reports the event count, elapsed time, achieved post rate, `http_422`, `http_503`, and the `event_time` bounds. A full day is `make backfill BACKFILL=23h`. `--backfill` must be shorter than 24 h, because ingestion rejects older events. The warmup posts to ingestion, which publishes the accepted events to Kafka.

`make seed-log` writes synthetic events straight into `transactions.raw` (no
ingestion HTTP). `make rebuild` stops `features-worker`, replays the Kafka
lookback into Redis, and rewrites `fs:meta` ([ADR-024](docs/adr/024-online-store-rebuild.md)).

Run checks locally:

```bash
make lint typecheck test   # ruff, mypy, unit tests
make test-int              # integration tests (require docker)
```

Interactive API docs: ingestion http://localhost:8000/docs, features
http://localhost:8001/docs, detection http://localhost:8002/docs, gateway
http://localhost:8080/docs. Swagger UI is public to read. Calling an operator
route needs a session cookie; `POST /v1/features` accepts `X-API-Key` or a
session (dev key in `infra/.env.example`). Exported specs:
[docs/openapi/](docs/openapi/).

## Degradation demo

Full script: [docs/guides/demo.md](docs/guides/demo.md). With the stack up
(`make secret up`) and the dashboard at http://localhost:8081:

```bash
make demo-check
make chaos-redis-stop    # features serve fallback; dashboard → Fallback mode (≤10 s)
make chaos-redis-start   # restore Redis + online writer/api → normal
# Redis data loss → rebuild (ADR-023 + ADR-024):
make chaos-redis-flush   # FLUSHALL → store_uninitialized fallback
make rebuild             # replay transactions.raw → restore fs:meta
```

KPI table for the evaluation chapter:
[`experiments/results/final/summary.md`](experiments/results/final/summary.md).
K3 smoke packs (oracle-fixed):
[`experiments/results/20261219-failures/`](experiments/results/20261219-failures/).
K5 rebuild pack: [`experiments/results/20261213-k5-rebuild/`](experiments/results/20261213-k5-rebuild/).
Semantics: [ADR-023](docs/adr/023-fallback-serving.md), [ADR-024](docs/adr/024-online-store-rebuild.md).

## Metrics

Prometheus scrapes metrics ports (ADR-014) and feeds consumer lag into the
system state stream (ADR-022). `make up` starts it on `127.0.0.1:9090`.
`make obs-up` remains as an alias. Baseline jobs are scraped when that profile
is up.

```bash
make up
```

UI: http://127.0.0.1:9090. Target health: http://127.0.0.1:9090/targets.

K1, feature-read latency p99:

```promql
histogram_quantile(0.99, sum by (le) (rate(features_request_duration_seconds_bucket[1m])))
```

K2, ingest-to-online p95:

```promql
histogram_quantile(0.95, sum by (le) (rate(features_event_to_online_seconds_bucket[1m])))
```

The same expressions are recorded as `features_request_duration_seconds:p99` and
`features_event_to_online_seconds:p95`.

## Documentation

Read in this order:

1. [Getting started](docs/guides/getting-started.md) — checkout to the first authenticated call
2. [Alert triage tutorial](docs/guides/alert-triage-tutorial.md) — operator workflow
3. [Gateway reference](docs/openapi/gateway.json) — OpenAPI for the public API (`make docs-build` writes a Redoc page)
4. [Error taxonomy](docs/api-errors.md)
5. [Changelog](docs/api-changelog.md)
6. [Architecture](docs/architecture.md)

Live streams are specified in [docs/asyncapi/](docs/asyncapi/). `make docs-lint` checks the OpenAPI and AsyncAPI files.

## Repository layout

```
services/        one directory per microservice (own pyproject, Dockerfile, tests)
dashboard/       operator SPA (nginx on :8081)
libs/schemas/    versioned message and API contracts (no business logic)
simulator/       load generator
infra/           docker-compose, Postgres/ClickHouse init scripts
docs/adr/        architecture decision records
docs/criteria/   diploma evaluation criteria — ADRs with compliance checklists
docs/db/         data dictionary, ER diagram
tools/           pan_scan — Luhn scan of Kafka, Postgres, Redis, ClickHouse, logs
```

## Security notes

- Raw PANs never cross the ingestion boundary: events carry an HMAC `card_token`
  (structurally enforced by the `TransactionEvent` contract), logs pass a PAN-masking
  filter, and `make pan-scan` checks Kafka, PostgreSQL, Redis, ClickHouse, and Compose logs.
- No secrets in the repository: the HMAC key is a compose secret, DB credentials come
  from the environment (`infra/.env.example`).
- Services connect to Postgres under per-service accounts with least-privilege grants
  (`infra/postgres/`); the application never runs as a superuser.

## License

MIT — see [LICENSE](LICENSE).
