# Experiments

**Diploma numbers:** [`results/final/summary.md`](results/final/summary.md)
(rebuild with `make exp-final` from [`final/packs.yaml`](final/packs.yaml)).

Measurement packs for diploma criteria K1/K2, Redis memory (R4), K3
failure experiments (T5.10), online/offline parity (K4), rebuild (K5),
writer restart (NFR-5), and alert latency (NFR-3).

| Experiment | Measures | Make |
| --- | --- | --- |
| [`final`](final/) | Pinned KPI table + charts for the evaluation chapter | `make exp-final` |
| [`k1_k2`](k1_k2/) | K1/K2 feature-read latency under write load | `make exp-k1k2` |
| ladder ([`k1_k2/ladder.py`](k1_k2/ladder.py)) | Read-path knee (RPS ladder) | `make exp-ladder` |
| [`failures`](failures/) | K3 availability under component faults | `make exp-failure` |
| [`parity`](parity/) | K4 online vs ClickHouse FINAL stream features | `make exp-parity` |
| [`rebuild`](rebuild/) | K5 rebuild time + US-4.3 post-parity | `make exp-rebuild` |
| [`restart`](restart/) | NFR-5 kill -9 writers under load | `make exp-restart` |
| [`alert_latency`](alert_latency/) | NFR-3 event → operator SSE alert | `make exp-alert-latency` |

## Online/offline parity / K4 (`make exp-parity`)

See [`parity/README.md`](parity/README.md). Frozen-slice compare of Redis stream
features to ClickHouse `events FINAL` at one T (ADR-005).

```bash
make exp-parity
make exp-parity CARDS=1000 MERCHANTS=500 LABEL=smoke
```

Stand pack: [`results/20261213-parity-stand/`](results/20261213-parity-stand/)
(VALID, K4=1.0).

## Rebuild / K5 (`make exp-rebuild`)

See [`rebuild/README.md`](rebuild/README.md). Seeds ~1M events into
`transactions.raw`, checks pre-parity, then `FLUSHALL` → `make rebuild` →
post-parity at 100% (US-4.3). K5 is rebuild `duration_s` (goal ≤ 300 s median).

```bash
make exp-rebuild
SKIP_SEED=1 make exp-rebuild RUNS=1
```

Stand pack: [`results/20261213-k5-rebuild/`](results/20261213-k5-rebuild/)
(VALID; ~1M events, post-parity 100%; laptop median `duration_s` ≈ 372 s with
bottleneck note in `report.md`).

## Writer restart / NFR-5 (`make exp-restart`)

See [`restart/README.md`](restart/README.md). Under simulator load, `kill -9`
online and/or offline writers, then prove lost=0 / duped=0 via full Redis and
ClickHouse counts plus parity 100%.

```bash
make exp-restart TARGET=both
# laptop-friendly load (acceptance pack):
make exp-restart TARGET=both TPS=50 DURATION=180
```

Stand pack: [`results/20261213-nfr5-restart-both/`](results/20261213-nfr5-restart-both/)
(NFR-5 PASS: lost=0, duped=0, parity K4=1.0 under `kill -9` of both writers).

## Alert latency / NFR-3 (`make exp-alert-latency`)

See [`alert_latency/README.md`](alert_latency/README.md). Sequential card burst
through ingestion; `t0` is the 202 on the 6th payment; `t1` is the matching
alert on the dashboard SSE stream. Idle first, then 200 TPS background load
with anomalies off. Goal: load p95 ≤ 5 s.

```bash
make exp-alert-latency
REPEATS=2 make exp-alert-latency
```

## Failure experiments / K3 (`make exp-failure`)

See [`failures/README.md`](failures/README.md). Default load **L = 50 RPS**.
Fast windows by default (10s / 20s / 10s). Fresh/stale probes use the
ClickHouse SQL oracle (M0); fallback probes use the `features.updates`
snapshot. Smoke packs after the oracle fix:
[`results/20261219-failures/`](results/20261219-failures/) (redis/stop and
clickhouse/stop VALID). The 20261127 pack is the pre-fix measurement and
must not be quoted for diploma K3 values.

```bash
make exp-failure C=redis F=stop
SKIP_SETUP=1 make exp-failures-all
# formal 10m fault: DURATION=600 BASELINE_S=120 RECOVERY_S=180 …
```

**Do not use** [`results/20261117-k1-k2/`](results/20261117-k1-k2/) for diploma
numbers: that pack is marked `validity: INVALID` (pipeline failure under read
load). Pre-fix HMGET ladder:
[`results/20261117-ladder-pre-adr016/`](results/20261117-ladder-pre-adr016/).
Post–ADR-016 smoke ladder: [`results/20261118-ladder/`](results/20261118-ladder/).
Under-write K1/K2 packs were VALID but not archived; the evaluation chapter
uses BA Table 2.1 targets via [`results/final/summary.md`](results/final/summary.md).
Supporting idle ladder: [`results/20261219-ladder-pipeline/`](results/20261219-ladder-pipeline/).

## Read-path ladder (`make exp-ladder`)

Direct `:8001` only, **no backfill / simulator**, steps **20 / 50 / 100 / 200 RPS ×
2 min**. Samples Redis `instantaneous_ops_per_sec`, `cmdstat_hmget`, docker CPU,
and consumer lag every ~5 s. Writes `experiments/results/<UTC-date>-ladder/` with
`ladder.md` (marks the knee). Use this before blaming gateway 429 or changing
ADR-002 merchant buckets. `LABEL=<name>` writes
`experiments/results/<UTC-date>-ladder-<name>/`. `RATES` and `DURATION` override
the default steps.

```bash
make exp-ladder
# or reuse a running stand:
SKIP_SETUP=1 make exp-ladder
SKIP_SETUP=1 LABEL=baseline RATES=100,200 make exp-ladder
```

## K1 analysis

K1 is p99 `POST /v1/features` ≤ 20 ms and p50 ≤ 5 ms at 200 RPS, measured on
the laptop with a direct read ladder (no simulator). November pack
[`results/20261118-ladder/`](results/20261118-ladder/) had a 200 RPS knee:
p50 8.85 ms, p99 675 ms.

M1 baseline on 2026-12-19 ([`results/20261219-ladder-baseline/`](results/20261219-ladder-baseline/)):

| RPS | p50 | p99 |
| ---: | ---: | ---: |
| 100 | 7.38 ms | 15.83 ms |
| 200 | 8.23 ms | 66.49 ms |

The py-spy profile ([`profile.svg`](results/20261219-ladder-baseline/profile.svg))
and Redis `commandstats` show where the time went:

- One request issued about 175 Redis commands, almost all `HGET`s inside
  `merchant_read.lua`. Redis `EVAL`/`EVALSHA` cost about 0.59 ms; SLOWLOG was
  empty; Redis CPU stayed near 20% at 200 RPS.
- Sequential p50 was about 9.7 ms, so the floor was Python and the event loop,
  not Redis CPU. The worker spent a large share of samples in
  `EpollSelector.select`, FastAPI routing, and `BaseHTTPMiddleware`.
- `features-api` CPU was about 168% at 200 RPS. When a read waited past the
  50 ms Redis budget (ADR-023), the API fell back to ClickHouse. Those
  fallbacks (580 / 24,001) inflated p99.

What we tried:

1. `uvicorn[standard]` (`uvloop` + `httptools`) and a pure ASGI request-id
   middleware. p50 fell to 6.39 ms at 200 RPS, but p99 rose to 308 ms because
   fallbacks rose to 1,526
   ([`results/20261219-ladder-uvloop-asgi/`](results/20261219-ladder-uvloop-asgi/)).
2. One Redis pipeline per request for watermarks, card zset, geo, and merchant
   Lua ([`results/20261219-ladder-pipeline/`](results/20261219-ladder-pipeline/)).
   At 200 RPS: p50 **5.16 ms**, p99 **13.82 ms**, fallback 1 / 24,000.
   API CPU fell to about 97%.

Knee after the pipeline: none on the 100/200 ladder. p99 at 200 RPS meets K1.
p50 is 5.16 ms, still 0.16 ms above the 5 ms bound. Next options if that
remainder matters: drop per-request info logs on the hot path, a 100–200 ms
watermark cache, or an O(1) materialized 24 h merchant counter on write
(ADR-002/016 stay unchanged until then). A second API instance is not needed
for this direct-read ladder.

## K1 / K2 + Redis (`make exp-k1k2`)

One command resets the stand (clean volumes), warms feature windows, samples
Redis, runs the simulator at 200 TPS, and measures three k6 targets
(direct `:8001`, gateway `:8080`, baseline `:8003`). Artifacts land in
`experiments/results/<UTC-date>-k1-k2/`:

- `config.json` — SHA, seeds/run-ids, warm-up, k6 knobs, `GATEWAY_RATE_LIMIT`,
  container memory limits, images, host CPU/RAM, load-generator placement
- `k6-direct.json`, `k6-gateway.json`, `k6-baseline.json`
- `prometheus.json` — K2 p95 windows and status shares
- `redis-memory.json` — `INFO memory`, `DBSIZE`, `MEMORY USAGE` samples
- `report.md` — comparison table and notes

### Prerequisites

- Docker Compose, `uv`, Python 3.12
- [k6](https://grafana.com/docs/k6/latest/set-up/install-k6/) on `PATH`
- See also [load/README.md](load/README.md) for the shared k6 scenario

### Run

```bash
make exp-k1k2
# faster pipeline check (same 30s warm-up, k6 1m per target):
make exp-k1k2-short
```

Environment overrides (optional): `BACKFILL`, `TPS`, `SEND_RATE`, `SEED`,
`RATE`, `DURATION`, `PAUSE_S`, `GATEWAY_RATE_LIMIT`, `MODE=short`.

### How long

| Mode | Warm-up | k6 | Rough wall clock |
|------|---------|----|------------------|
| default (`exp-k1k2`) | `BACKFILL=30s` (~6k events, quick catch-up) | 3×10m @ 200 RPS | **~40 min** |
| short (`exp-k1k2-short`) | same 30s | 3×1m @ 50 RPS | ~10–15 min |
| deeper warm-up | `BACKFILL=3m` or `23h` | 3×10m | minutes to ~1+ day for catch-up |

Default warm-up is **not** a full-day ADR-002 replay. Redis will be far below
the ~1.5 GB estimate; 24h windows are only partially filled. For a day-scale
check later: `BACKFILL=23h make exp-k1k2`.

### Traps

- Gateway defaults to 100 req/s (ADR-008). The experiment sets
  `GATEWAY_RATE_LIMIT=400/second` so a 200 RPS gateway run does not flood with
  429.
- Read load is measured **under write load**: the simulator keeps 200 TPS for
  the whole k6 window. Without that, K1 is understated and K2 is not observed.
- k6 runs with `--no-thresholds` so a missed K1 still produces a full results
  pack; misses are called out in `report.md` under **Causes**.
- The load generator (k6) runs on the **same host** as Compose in this make
  target; that is recorded in `config.json` / `report.md`.

### SQL baseline stand

Profile `baseline` (ADR-015) is started by the orchestrator. It is a measurement
stand, not a product service.
