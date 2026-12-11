# ADR-023: Fallback serving

- **Status:** Accepted
- **Date:** 2026-11-26
- **Related:** US-3.3, US-3.4, K3, R5; ADR-004, ADR-013, ADR-022; T5.0–T5.7

## Context

ADR-013 left `FeatureStatus.fallback` unspecified until stage 5. Without a
strict definition of a correct fallback value, K3 cannot be measured and R5
cannot be checked. Feature reads must keep answering when Redis is down, using
the offline store without cascading readiness through the gateway.

## Decision

### Source

The last known snapshot per entity comes from
`featurestore.feature_snapshots`:

```sql
argMax(tuple(features, ingest_time, event_time), (event_time, ingest_time))
```

filtered by `event_time >= now() - 24h`. No row, or only rows older than 24 h,
yields catalog `default` for that entity: every online window would already
have expired.

### Response fields

- `status=fallback`
- `value` from the snapshot map
- `as_of` = snapshot `ingest_time`
- `age_ms` = now − `as_of`
- `stale_after` thresholds are not applied on the fallback path
- `geo_velocity_kmh` is always `default` (coordinates live only in Redis)

### Known limitation

While Redis is down the online writer does not publish `features.updates`.
Snapshots freeze at the outage moment: windows do not decay and events during
the outage are invisible. Detection also stops receiving snapshots and does
not create alerts. Recomputing windows from `events` is future work and would
break ADR-004's rule that SQL is an oracle only.

### Fallback triggers

- Circuit breaker open
- Redis timeout or connection error while the breaker is closed (that request)
- Store not initialized (`fs:meta` missing — T5.7)

`ResponseError` (Lua script / key type) is a bug → HTTP 500, not fallback.

### Breaker parameters

- Per-call Redis budget `T_redis` starts at 5 ms in the design doc; the
  measured value from T5.1 is **50 ms**
- Open after N = 5 consecutive failures
- Half-open probe once per 1 s open interval
- Close after 3 successful probes
- One breaker per uvicorn worker (four independent states) — a deliberate
  simplification

### Timeout budget

`T_redis` plus ClickHouse (connect 100 ms, query 300 ms) must stay under the
gateway's 2 s read timeout so clients see fallback, not 504.

### Both stores down

HTTP 200, every feature `default`, one degradation-journal row with
`both_stores_down`. Those responses are outside K3.

### `/ready` (features-api)

- HTTP 200 for `mode=normal` (Redis up and initialized) and `mode=fallback`
  (Redis down or empty, ClickHouse up)
- HTTP 503 only when both stores are down, or on a partition-count mismatch
  (`reason=partition_mismatch`)
- Body: `status`, `mode`, `redis`, `clickhouse`, `postgres`; Postgres is
  informational and never gates the status code

Gateway `/ready` stays HTTP 200 when the gateway process can serve; upstream
probe results are informational in the body only.

### K3

For a component-X outage lasting 10 minutes under constant load L RPS:

> K3 = share of responses with HTTP 200, a scenario-legal status, and a value
> matching the oracle.

Transition seconds after the outage starts are not excluded. L is the maximum
stable RPS from F7.

### Oracle

- Fallback: the last `FeatureSnapshot` for the entity read directly from
  `features.updates` (independent of ClickHouse). Comparing to `argMax` in the
  same ClickHouse would be tautological.
- Fresh/stale: the value served before the outage for entities with no new
  events.

### Degradation reasons (closed enum)

`redis_breaker_open`, `redis_timeout`, `redis_connection`,
`store_uninitialized`, `writer_lag`, `no_data`, `clickhouse_unavailable`,
`both_stores_down`.

## Alternatives considered

- **Recompute windows from `events` during Redis outage** — second feature
  implementation; violates ADR-004 oracle-only SQL.
- **HTTP 503 instead of `default` when both stores are down** — contradicts the
  design-doc failure table and removes a usable scoring response.

### Stage-6 rebuild contract (checklist)

After Redis data loss, rebuild is: FLUSH (or empty volume) → replay from Kafka →
write ``fs:meta`` with ``generation+1`` and ``source=rebuild`` only at the end.
While replay runs, the API serves fallback (`store_uninitialized` until meta
exists). ``make rebuild`` is the operator entry point (stage 6); this ADR only
fixes the marker semantics. Full procedure: [ADR-024](024-online-store-rebuild.md).

## Consequences

- Snapshot age grows for the whole Redis outage; `as_of` / `age_ms` make that
  explicit.
- Readiness no longer cascades Redis failure through features-api healthchecks
  into ALB deregistration while fallback still works.
- System stream `mode=fallback` (ADR-022) can key off features-api `/ready`.
- Missing ``fs:meta`` is an explicit fallback trigger; heartbeat must not recreate
  empty ``wm:*`` after FLUSHALL (T5.7).
