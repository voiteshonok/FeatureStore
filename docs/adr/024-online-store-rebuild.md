# ADR-024: Online store rebuild

- **Status:** Accepted
- **Date:** 2026-12-11
- **Related:** K5, US-4.3, NFR-5; ADR-003, ADR-005, ADR-007, ADR-017, ADR-023

## Context

After Redis data loss with committed Kafka offsets still present, the online
writer halts: `_ensure_store_meta` finds no `fs:meta`, refuses to bootstrap, and
logs `store uninitialized; run make rebuild`. The features API serves fallback
with `store_uninitialized` (ADR-023). There is no rebuild command yet. K5
(rebuild ≤ 5 min for 1 M events) and US-4.3 (parity after Redis loss) need a
defined operator procedure that restores exactly the live 24 h window without
publishing a flood of snapshots.

## Decision

### 1. Procedure

`make rebuild` stops `features-worker`, runs a one-shot
`python -m features.rebuild --flush` in the worker image (ADR-007) via a
compose service `features-rebuild` under profile `tools`, then starts
`features-worker` again.

### 2. What rebuild does

1. Read the previous `fs:meta.generation` (if any).
2. `FLUSHDB`.
3. For each partition of `transactions.raw`: `start` =
   `offsets_for_times(now − 24 h − 60 s)` (no matching record → `start = end`);
   `end` = the partition end offset at rebuild start.
4. Replay `[start, end)` with the same `apply.lua` as the online writer, with a
   flag that does not require `fs:meta`.
5. At the end only, write `fs:meta` with `generation + 1` and `source=rebuild`.

### 3. No rebuild consumer group

Rebuild uses `assign()` and does not commit. The online group `online-writer` is
left alone. After restart the worker seeks to `watermark + 1` (ADR-003) and
catches up events that arrived while rebuild ran.

### 4. No snapshots during rebuild

Rebuild does not publish to `features.updates`. Otherwise detection would see a
wave of old alerts and the offline writer would insert duplicate
`feature_snapshots`.

### 5. Why 24 h + 60 s is enough

Kafka record timestamps are CreateTime from the ingestion producer. Ingestion
does not pass `timestamp_ms` to `send_and_wait`, and `transactions.raw` is not
configured with `message.timestamp.type=LogAppendTime`, so `record_ts` is set
after `ingest_time` and `ingest_time ≤ record_ts`. Ingestion rejects
`event_time > ingest_time + 5 s` (ADR-000). Therefore a record with
`record_ts < now − 24 h − 5 s` has `event_time < now − 24 h` and lies outside
every online window, including the 1 440 merchant minute buckets. The extra
60 s covers the minute-bucket boundary. Rebuild time then depends on recent
volume, not unbounded retention. This supersedes the ADR-003 note that rebuild
replays the log from the beginning.

### 6. Stale events in the range

Events whose absolute expiry is already past get `PEXPIREAT` in the past and
are deleted immediately (ADR-017). Rebuild restores exactly the live 24 h
window.

### 7. Failure mid-run

A second run with `--flush` starts over; rebuild is idempotent. Without
`--flush`, if `fs:meta` already exists the command refuses to run (protects a
live store).

### 8. Serving during rebuild

While `fs:meta` is missing the API answers fallback with `store_uninitialized`
(ADR-023); the dashboard shows fallback mode. That is an intentional demo step.

### 9. Method boundary for K5

The 1 M events used for the K5 measurement are written straight into
`transactions.raw` by `tools/seed_log` (T6.2), bypassing HTTP ingestion. K5
measures replay, not accept path; ingestion tops out around 130 events/s, so
1 M through ingestion would take about two hours.

## Alternatives considered

- **Reset `online-writer` offsets to earliest and run the normal worker** —
  the worker publishes snapshots, is slower (no pipelining), and needs
  “no `fs:meta`” logic on the hot path.
- **Replay the entire log from the beginning** — wall time grows with
  retention (`retention.ms=-1` on `transactions.raw`).
- **Restore Redis from ClickHouse `feature_snapshots`** — a snapshot holds
  feature values at an event, not the composition of the window; the raw
  window state cannot be rebuilt from it.

## Consequences

- Rebuild is an operator action, not automatic. The worker already does not
  self-start after Redis loss (T5.7).
- K5 scales with the number of events in the last 24 h, not with total log
  length.
- Implementation of `features.rebuild`, the compose service, and `make rebuild`
  follows in stage 6 (T6.3); this ADR fixes the contract.
