# Criterion: Real-time Analytics

## Architecture Decision Record

### Status

Status: Accepted · Date: 2026-12-10 · Category: **Stream processing + server push (Kafka → Redis windows → SSE)**

### Context

The product scores card payments for fraud. A rule such as "more than 5 payments on
one card within a minute" is only useful while the payment is still being
authorised: a feature that arrives a minute late describes a fraud that has already
happened. The business analysis and the system design fix the targets:

- **K2** — an event is reflected in the online feature store within 2 s (p95);
- **NFR-3 / US-5.1** — an operator sees an alert within 5 s of the triggering event;
- **US-6.2** — an operator sees a stopped component within 10 s.

The data cannot be prepared in advance: features are windows over the most recent
events, and alerts depend on the order and timing of payments. The rubric also
forbids client polling and scheduled refresh, so the dashboard must be fed by a
push channel driven by the event stream itself.

### Decision

- **Event stream:** every payment is a `POST /v1/events` to ingestion, which
  validates it, replaces the PAN with an HMAC token and publishes a
  `TransactionEvent` to Kafka `transactions.raw` (4 partitions, keyed by card token).
- **Processing:** `features-worker` (consumer group `online-writer`) applies each
  event to Redis in one atomic Lua script — exact sliding windows per card, minute and
  hour buckets per merchant — and publishes the resulting `FeatureSnapshot` to
  `features.updates`. Detection (group `detection`) evaluates the alert rules on every
  snapshot and keeps a 60-second live statistics window.
- **Serving:** current state over REST (`POST /v1/features`, `GET /v1/alerts`);
  changes over **Server-Sent Events**: `GET /v1/stream/alerts` (alerts from Postgres
  `LISTEN/NOTIFY` after commit, statistics every second) and `GET /v1/stream/system`
  (component health, pushed on change). Both go through the gateway, which checks the
  operator session.
- **Client:** one `fetch`-based SSE reader per tab, Redux store, charts that update
  in place, a banner when the stream is down, resume with `Last-Event-ID`.

Details: [ADR-002](../adr/002-redis-windows.md), [ADR-016](../adr/016-merchant-two-level-buckets.md),
[ADR-021](../adr/021-live-stream-dashboard.md), [ADR-022](../adr/022-system-state-stream.md).

### Alternatives considered

| Alternative | Pros | Cons | Why not chosen |
| --- | --- | --- | --- |
| Client polling (REST every N s) | Simplest client | Load grows with open tabs; delay up to N s; forbidden by the rubric | Rejected |
| WebSocket | Bidirectional, binary frames | The dashboard only receives; needs its own reconnect and resume logic; harder through HTTP proxies | SSE gives reconnect, `retry` and `Last-Event-ID` over plain HTTP |
| Flink / Kafka Streams / Spark Streaming | Managed state, windowing DSL, exactly-once | A JVM cluster for 4 features; heavier to operate and to break on purpose in the failure experiments | A Python consumer + Redis Lua covers the windows with atomic updates |
| Scheduled SQL aggregation (cron over Postgres) | No stream infrastructure | Minutes of delay; forbidden by the rubric | Kept only as the measured baseline ([ADR-015](../adr/015-sql-baseline.md)) |
| RabbitMQ / NATS instead of Kafka | Lighter brokers | No durable, replayable log: the offline store and the rebuild need to re-read history by offset | Kafka |
| Polling Prometheus for live TPS | Data already there | Scheduled fetch, not an event stream | Statistics are computed on the consumer path |

### Consequences

Positive: an event reaches the dashboard through the same pipeline that serves
the scoring API, so the dashboard shows what the system actually computes. One hub
per process fans out to all clients, so a new tab adds no load on Kafka, Redis or
Postgres. Negative: the in-process hub keeps live statistics per detection replica
(see Scaling). Neutral: SSE is one-way; operator actions (acknowledge, resolve) go
over REST and come back through the stream as `op: updated`.

## What counts as real-time

| Data | Real-time? | Target delay | Reasoning |
| --- | --- | --- | --- |
| Payment event → features in Redis | Yes | ≤ 2 s p95 (K2) | Scoring reads features during authorisation; card features are marked stale after 5 s ([ADR-013](../adr/013-freshness-semantics.md)) |
| Payment event → alert on the dashboard | Yes | ≤ 5 s (NFR-3) | An operator can still block the card before the next attempts |
| Live statistics (events/s, alerts per rule, p50/p95) | Yes | 1 s refresh | Pushed once per second from a 60 s window |
| Component status, fallback mode | Yes | ≤ 10 s (US-6.2) | Probes every 2 s (HTTP) and 5 s (Prometheus lag), pushed only on change |
| Merchant features (24 h decline rate) | Near real-time | stale after 30 s | Slow-moving aggregate over minute and hour buckets |
| Alert history, rules, catalog | No | on request | Reference data, read over REST |

The rubric's 10-second ceiling is respected everywhere; the tightest target is 2 s.

## Event path

```mermaid
flowchart LR
  SIM["Simulator<br/>(trigger: card payment)"] -- "HTTP POST /v1/events<br/>JSON PaymentIn" --> ING["ingestion<br/>validate, PAN → HMAC token"]
  ING -- "Kafka transactions.raw<br/>JSON TransactionEvent, key = card_token" --> FW["features-worker<br/>Lua windows in Redis"]
  FW <--> R[("Redis<br/>online store")]
  FW -- "Kafka features.updates<br/>JSON FeatureSnapshot" --> DET["detection<br/>rules + 60 s stats"]
  DET -- "INSERT alert" --> PG[("PostgreSQL<br/>detection.alerts")]
  PG -- "NOTIFY detection_alerts<br/>after commit" --> DET
  DET -- "SSE alert / stats / reset" --> GW["gateway<br/>session + RBAC"]
  GW -- "SSE system snapshot / change" --> UI
  GW -- "SSE via nginx /api" --> UI["Dashboard<br/>Overview, Alerts"]
  UI -. "REST current state<br/>GET /v1/alerts, POST /v1/features" .-> GW
```

| Hop | Protocol | Format | Code |
| --- | --- | --- | --- |
| Simulator → ingestion | HTTP `POST /v1/events`, 202 | JSON `PaymentIn` | `simulator/`, `services/ingestion/src/ingestion/app.py` |
| ingestion → features-worker | Kafka `transactions.raw` | JSON `TransactionEvent` | `ingestion/publisher.py`, `features/worker.py` |
| features-worker → detection | Kafka `features.updates` | JSON `FeatureSnapshot` | `features/worker.py`, `detection/consumer.py` |
| detection → detection (alerts) | Postgres `LISTEN/NOTIFY` | `{"alert_id", "op"}` | `infra/postgres/40-alerts-ui.sql`, `detection/live/listener.py` |
| detection → gateway → browser | SSE `GET /v1/stream/alerts` | `alert`, `stats`, `reset` events | `detection/live/`, `gateway/proxy.py` |
| gateway → browser | SSE `GET /v1/stream/system` | `snapshot`, `change` events | `gateway/system/` |
| browser | `fetch` stream reader | SSE frames → Redux | `dashboard/src/features/stream/` |

## Event source and data format

The source is a payment simulator that sends card authorisations at a configured
rate with realistic distributions (card population, merchants, amounts, declines,
duplicates, late events) and optional anomaly scenarios: velocity bursts on one
card, merchants with a high decline rate, impossible travel. On the public stand it runs
without stopping (`simulator-live` in `infra/compose.prod.yml`: 20 events/s,
anomalies on, restarted every 24 h with a new run id so event ids never repeat).
Locally it runs for a given duration (`make demo`: 50 events/s for 5 minutes); a
separate `burst` command sends one velocity burst on demand.

Synthetic data is a requirement, not a shortcut: real PANs may not leave a PCI DSS
environment. Every synthetic event still goes through validation, tokenisation,
idempotency, Kafka and the windowing code, so the dashboard shows values the
system computed, not numbers generated for the chart.

Schemas live in `libs/schemas` (Pydantic, `schema_version: 1`); the SSE contracts
are in [docs/asyncapi/alerts-stream.yaml](../asyncapi/alerts-stream.yaml) and
[docs/asyncapi/system-stream.yaml](../asyncapi/system-stream.yaml).

| Message | Key fields |
| --- | --- |
| `PaymentIn` (HTTP) | `event_id`, `payment_id`, `pan`, `merchant_id`, `amount_minor`, `currency`, `status`, `event_time`, `lat`, `lon` |
| `TransactionEvent` (Kafka) | as above, `pan` replaced by `card_token`, plus `ingest_time` |
| `FeatureSnapshot` (Kafka) | `entity_type`, `entity_id`, `event_id`, `event_time`, `ingest_time`, `features`, `source_partition`, `source_offset` |
| `alert` (SSE) | `id` (stream id), `op`, `alert_id`, `rule_name`, `status`, `entity`, `entity_id` (masked), `created_at` |
| `stats` (SSE) | `events_per_s`, `events_per_s_avg_60s`, `alerts_60s_by_rule`, `latency_p50_ms`, `latency_p95_ms`, `active_cards_60s` |
| `snapshot` / `change` (SSE) | `mode` (`normal` / `degraded` / `fallback`), `components[]` with `status`, `checked_at`, `lag` |

Example frame:

```text
event: alert
id: 42
data: {"id":42,"op":"created","rule_name":"card_velocity_burst","status":"open","entity":"card","entity_id":"c0ff…e00",...}
```

## Architecture by layer

| Layer | Components | What happens |
| --- | --- | --- |
| Ingestion | ingestion, Kafka `transactions.raw` | Validation, PAN tokenisation, idempotency window in Postgres, durable ordered log per card |
| Processing | features-worker, detection | Atomic window updates in Redis Lua; snapshot per event; rule evaluation; 60 s statistics in 1 s buckets |
| Storage / serving | Redis, Postgres, Kafka `features.updates`, gateway | Online features (ms reads), alerts with lifecycle, REST for current state, SSE for changes |

### Windowed and combined metrics

| Metric | Window | How it is computed |
| --- | --- | --- |
| `card_cnt_1m` | 1 min, exact | One sorted set per card scored by `event_time` covering 24 h, so 1 h and 24 h windows are range queries on the same key; old members trimmed ([ADR-002](../adr/002-redis-windows.md)) |
| `merchant_cnt_24h`, `merchant_decline_rate_24h` | 24 h, minute granularity | Minute and hour buckets in one hash per merchant, summed inside Redis in one `EVAL` ([ADR-016](../adr/016-merchant-two-level-buckets.md)) |
| `geo_velocity_kmh` | between consecutive payments | Distance / time on read |
| `merchant_decline_wave` alert | 24 h | Combined rule: decline rate > 0.35 **and** at least 20 payments |
| Live `events/s`, `alerts_60s_by_rule`, `latency_p50/p95_ms`, `active_cards_60s` | 60 s sliding, 1 s buckets | `detection/live/stats.py`, fixed latency buckets for percentiles |

## Technology choices

- **Kafka** — durable, replayable log. Online and offline writers read the same
  events independently and catch up after an outage from their own offsets
  ([ADR-001](../adr/001-consumer-groups.md)); the rebuild re-reads history by offset.
  Keying by card token keeps one card's events in order on one partition.
- **Redis** — sub-millisecond reads for scoring and atomic multi-key updates in Lua,
  so a window and its watermark never diverge. AOF for restarts.
- **PostgreSQL `LISTEN/NOTIFY`** — alerts reach the stream only after commit, so a
  rolled-back insert never appears, and status changes by other operators are pushed
  the same way.
- **SSE** — one-way push over plain HTTP, built-in `retry` and `Last-Event-ID`,
  passes nginx and Caddy with buffering off.

## Scaling

- **Processors.** Topics have 4 partitions, so `features-worker` and detection scale
  to 4 instances each by starting more containers in the same consumer group; Kafka
  rebalances partitions. Card ordering is preserved because the key is the card token.
- **Increased event load.** Add partitions together with workers; Redis work per
  event is one Lua call. Merchant reads were cut from 1,440 to about 140 hash fields
  per request by two-level buckets (ADR-016).
- **More dashboard clients.** Each process has one hub: an event is serialised once and
  put into per-client bounded queues (100 messages). A slow client is dropped instead of
  slowing others; a cap of 200 subscribers per process answers `503`. System status is
  probed once for all clients (`test_collector_probe_count_independent_of_subscribers`).
  More clients → more detection/gateway replicas behind the load balancer; every
  replica receives `NOTIFY`, so alerts stay complete.
- **Limit.** Live statistics are computed per detection replica from that replica's
  partitions; with several replicas they need a dedicated stats consumer group
  (ADR-021, Known limitations).

## Fault tolerance

| Failure | Behaviour | Code / test |
| --- | --- | --- |
| Client loses the connection | Reconnect after server `retry: 3000`; HTTP errors back off 1 s → 30 s with jitter after checking the session | `sseClient.ts`, `reconnectDelay.ts` + tests |
| Client missed events | `Last-Event-ID` replays from a 500-event ring buffer; outside it the server sends `reset` and the client reloads over REST | `broadcast.py`, `test_replay_from_last_event_id`, `test_gap_sends_reset` |
| Stream silent | `: ping` every 15 s; the banner appears after 3 s without a connection or 20 s without any frame | `sse.py`, `streamSelectors.ts`, `StaleBanner.test.tsx` |
| Postgres connection for `LISTEN` drops | Reconnect with backoff 1 s → 30 s, `reset` to all clients | `listener.py` |
| Slow client | Dropped when its queue overflows, counted in `detection_stream_dropped_total` | `test_queue_overflow_drops_subscriber` |
| Redis / worker down | Feature reads fall back to ClickHouse snapshots; the system stream switches to `fallback` | [ADR-023](../adr/023-fallback-serving.md) |
| Consumer restart | Offsets committed after apply; Redis watermarks skip already applied offsets | [ADR-003](../adr/003-delivery-semantics.md) |

## Security and data protection

- **Authentication.** Both streams require an operator session (JWT in an HttpOnly
  cookie, [ADR-020](../adr/020-operator-authentication.md)). A machine API key cannot
  open a stream (`test_scoring_key_cannot_open_stream`); an anonymous request gets 401.
  The gateway closes the stream when the JWT expires, so a revoked session does not
  keep receiving events.
- **Access restrictions.** Ingestion, detection, Prometheus and every `/metrics`
  endpoint are not published outside the host; only the gateway and the dashboard are
  reachable (through Caddy with TLS on the public stand). Rate limits apply to opening
  a stream.
- **Masking.** The PAN never leaves ingestion: it becomes an HMAC-SHA-256 token
  before Kafka. In the stream the token is shortened further to `ab12…ef`
  (`detection/live/mask.py`); the full token is shown only on the REST alert card to a
  logged-in operator. Logs are PAN-masked at the formatter; `make pan-scan` checks
  Kafka, Postgres, Redis, ClickHouse and container logs for Luhn-valid PANs.
- **Integrity.** Alerts are pushed only after the transaction commits; stream ids are
  monotonic, and a gap is reported with `reset` instead of silently skipped.

## Latency in operation

No formal latency measurement is part of this criterion (see Known limitations). The
running system exposes its own delay:

- the Overview tiles show p50/p95 from event ingestion to detection, refreshed every
  second;
- Prometheus: `features_event_to_online_seconds` (recording rule `:p95`),
  `detection_event_to_alert_seconds`, `detection_stream_delivery_seconds`;
- every feature value carries `age_ms` and a freshness flag.

## How to see it

**Public stand:** `https://featurestore-vv.duckdns.org` — live traffic 24/7.
Reviewers log in with the `viewer` account sent with the submission (read-only
role). The Overview tiles and charts move without a reload; new alerts appear in
Recent alerts and as a banner on the Alerts page.

An on-demand alert on the stand (operator, Session Manager shell on the instance;
use a new `--card-index` each time: one card has at most one open alert per rule):

```bash
cd /opt/featurestore && IMAGE_TAG=$(git describe --tags --always --dirty) \
  docker compose -f infra/docker-compose.yml -f infra/compose.prod.yml --profile sim \
  run --rm --no-deps simulator burst --card-index 12345 --count 12 --seed 42 \
  --url http://ingestion:8000
```

**Locally:**

```bash
make secret && make up   # stack, dashboard on http://localhost:8081
make demo                # 50 events/s for 5 min with anomaly scenarios
# one velocity burst on a chosen card -> card_velocity_burst alert within seconds
docker compose -f infra/docker-compose.yml --profile sim run --rm simulator \
  burst --card-index 12345 --count 12 --seed 42 --url http://ingestion:8000
```

Log in with a seeded local operator (`viewer@featurestore.local` / `demo-viewer-pass`,
local environment only), open Overview: the tiles and charts move with the traffic,
the burst appears in Recent alerts. To see the connection-lost banner, switch the browser
offline (DevTools → Network → Offline) or stop the alert source
(`docker compose -f infra/docker-compose.yml stop detection`); go back online or
start detection again and the stream resumes on its own.

## Requirements checklist (rubric: minimum)

| # | Requirement | Status | Evidence |
| --- | --- | --- | --- |
| 1 | At least one real event type in near real-time | ✅ | Card payments, `POST /v1/events` → `transactions.raw`; continuous on the public stand (`simulator-live`) |
| 2 | Full event path: source + trigger → backend → channel → UI | ✅ | Event path |
| 3 | What is real-time and the target delay, with reasoning | ✅ | What counts as real-time |
| 4 | Event source and transfer format | ✅ | Event source and data format; AsyncAPI files |
| 5 | Real-time reception (SSE) | ✅ | `GET /v1/stream/alerts`, `GET /v1/stream/system` |
| 6 | Processing as events arrive | ✅ | `features/apply.lua`, `detection/rules.py`, `detection/live/stats.py` |
| 7 | API for the current state | ✅ | `POST /v1/features`, `GET /v1/alerts`, `snapshot` on connect |
| 8 | Processing logic isolated | ✅ | Services `features-worker`, detection; package `detection/live/` |
| 9 | FE updates without reload | ✅ | `dashboard/src/features/stream/` (`sseClient.ts`, `streamSlice.ts`, `EventsChart.tsx`, `AlertsByRuleChart.tsx`) |
| 10 | Message when the connection is lost | ✅ | `StaleBanner.tsx`, `statusCopy.ts`; tests `StaleBanner.test.tsx`, `streamSelectors.test.ts` |

### Restrictions

| Restriction | Status | Note |
| --- | --- | --- |
| Manual refresh only (button, reload, repeated request) | ✅ none | Push only; no refresh button for live data |
| Scheduled updates without an event stream | ✅ none | Live data follows events; the server-side health probe is composed once and pushed on change (ADR-022) |
| Plain SQL without stream processing | ✅ none | SQL aggregation exists only as the measured baseline (ADR-015) |
| Static or pre-prepared data | ✅ none | Events generated and processed live |
| Simulated stream (random numbers on the chart) | ✅ none | Charts plot values computed by detection from Kafka |
| Delay above 10 s without explanation | ✅ | Targets 1–5 s; 10 s only for component status, from US-6.2 |

## Maximum requirements

| Group | Item | Status | Evidence |
| --- | --- | --- | --- |
| Documentation | Layers ingestion / processing / storage-serving | ✅ | Architecture by layer |
| | Technology choices justified | ✅ | ADR alternatives, Technology choices |
| | Scaling patterns | ✅ | Scaling |
| | Integrity and stream security | ✅ | Security and data protection |
| Implementation | Low latency for many clients | ⚠️ | Bounded per-client queues, slow-client drop, 200-subscriber cap, one probe for all clients; tests `test_subscriber_cap`, `test_queue_overflow_drops_subscriber`, `test_collector_probe_count_independent_of_subscribers`; no load measurement |
| | Stream-processing technologies | ✅ | Kafka, Redis Lua, `LISTEN/NOTIFY` |
| | Windowed, complex and combined metrics | ✅ | Windowed and combined metrics |
| | Fault tolerance: reconnection, errors, retries | ✅ | Fault tolerance |
| | Masking of personal data in the stream | ✅ | HMAC token (`ingestion/tokenize.py`), `detection/live/mask.py`, `test_live_mask.py`, `make pan-scan` |
| | Smooth, reliable visualisation with practical value | ✅ | Overview (tiles, events chart, alerts by rule, recent alerts, system grid), Alerts (new-alerts banner) |

## Known limitations

| Limitation | Impact | Potential solution |
| --- | --- | --- |
| No formal end-to-end latency measurement | K2 and NFR-3 are design targets with live indicators, not measured results; the November K1/K2 pack is invalid | Stage 7: k6 + Prometheus run at fixed load |
| Live statistics per detection replica | With several replicas each shows its own partitions | Dedicated stats consumer group or aggregation in the gateway |
| Ring buffer in memory | After a detection restart clients get `reset` and reload over REST instead of a replay | Acceptable: alerts are durable in Postgres |
| Fan-out not load-tested | Behaviour with hundreds of real browsers on one host not observed | Load test with an SSE client pool |
| `impossible_travel` rule disabled | Geo velocity is computed but does not raise alerts | Enable after threshold tuning |
| Synthetic event source | Distributions are modelled, not observed | Replay of an anonymised real dataset |

Online Redis windows are rebuilt from Kafka with `make rebuild`
([ADR-024](../adr/024-online-store-rebuild.md)); K5 pack:
[`experiments/results/20261213-k5-rebuild/`](../../experiments/results/20261213-k5-rebuild/).

## References

- [docs/architecture.md](../architecture.md) — Live stream (SSE)
- ADR-002, ADR-013, ADR-016, ADR-021, ADR-022, ADR-023 in [docs/adr/](../adr/)
- [docs/asyncapi/alerts-stream.yaml](../asyncapi/alerts-stream.yaml), [docs/asyncapi/system-stream.yaml](../asyncapi/system-stream.yaml)
- `services/detection/src/detection/live/`, `services/gateway/src/gateway/system/`, `services/features/src/features/apply.lua`
- `dashboard/src/features/stream/`
