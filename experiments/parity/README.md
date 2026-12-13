# Online/offline parity (K4)

Compares stream features from Redis (online) to the same windows computed from
ClickHouse `featurestore.events FINAL` (offline oracle). On-demand features
such as `geo_velocity_kmh` are excluded (ADR-005).

## Preconditions

Before sampling, the runner waits for a **frozen slice** (default 300 s):

1. Online writer caught up: Redis watermark per partition equals `end_offset - 1`
   (empty partitions have no watermark).
2. Offline writer caught up: `offline-writer` committed offset equals `end_offset`.
3. `end_offsets` of `transactions.raw` do not move for 10 s (simulator stopped).

If the wait times out, the pack is `validity: INVALID` and exit code is 2.

## One T for the whole sample

`T` is wall-clock `now` after preconditions (or `--t-ms`). Every entity is read
and oracled at that same T so K4 is a single frozen snapshot, not a moving
window across the run.

## Command

```bash
# Simulator must be stopped. Stand already has history (backfill or seed-log).
make exp-parity
make exp-parity CARDS=1000 MERCHANTS=500 LABEL=smoke
```

Artifacts land in `experiments/results/<UTC-date>-parity[-label]/`:

- `config.json` — git SHA, seed, T, offsets, sample sizes
- `mismatches.csv` — hashed entity ids only (no card tokens)
- `report.md` — `validity`, K4, per-feature table, first mismatches

Exit codes: `0` VALID and K4 ≥ threshold (default 0.999), `1` K4 below
threshold, `2` INVALID (preconditions failed).

## Reading the report

K4 is the share of **entities** whose every stream feature matched. Pair rate
is the share of `(entity, feature)` cells. A single broken merchant field drops
that merchant from K4 but only one pair in the pair rate.
