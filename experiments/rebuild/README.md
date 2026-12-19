# Rebuild → parity (K5 / US-4.3)

Measures **K5**: how long a Kafka lookback rebuild takes to restore Redis after
`FLUSHALL`, and **US-4.3**: whether online stream features match ClickHouse
`FINAL` at **100%** after rebuild.

## Why a new T after rebuild

Do **not** compare Redis before vs after rebuild at the same old `T`. During
rebuild, keys at the left edge of the 24h window expire (TTL from `event_time`,
ADR-017), so a correct store can look “different”. US-4.3 is checked as:
**parity vs ClickHouse at a new T taken after rebuild = 100%**. Pre-parity only
proves the stand was consistent before the fault.

## Flow

1. Optional stand reset + `seed-log` (1M events / 23h by default).
2. Frozen-slice wait → `parity` (pre, threshold 0.999).
3. For each run: `FLUSHALL` → confirm `X-Feature-Source` fallback → `make rebuild`
   → wait until gateway serves `online` → frozen slice → parity (post, 1.0).
4. Pack under `experiments/results/<UTC-date>-k5-rebuild/`.

K5 time is `duration_s` from the rebuild JSON summary (pure replay), not wall
clock including Docker start. Recovery time is wall clock from `FLUSHALL` to
the first gateway response with `X-Feature-Source: online`.

## Command

```bash
# Full K5 (long): clean stand, seed 1M, 3 rebuilds
make exp-rebuild

# Reuse an already seeded frozen stand
SKIP_SEED=1 make exp-rebuild RUNS=1

# Smaller smoke
SKIP_SEED=1 make exp-rebuild RUNS=1 EVENTS=100000 CARDS=500 MERCHANTS=200
```

## Reading the pack

- `report.md` — first line after title: `validity: VALID|INVALID …`
- Table: per-run `events_read`, `duration_s`, events/s, recovery, post K4
- Median / min–max K5 vs 300 s goal
- If `events_read` &lt; `EVENTS`, lookback (24h+60s) explains the gap
- Nested `parity-pre/`, `parity-post-<i>/`, `rebuild-<i>.json`
