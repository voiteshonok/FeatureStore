# Writer restart under load (NFR-5)

Proves that `kill -9` of the online writer (`features-worker`) and/or offline
writer (`features-offline`) under simulator load loses **0** events and
duplicates **0** (ADR-003 / ADR-017 / ADR-018).

## Flow

1. Clean stand (`make clean && make secret && make up`) — no backfill, so all
   events stay inside the 24h window.
2. Simulator at `--tps` for `--duration` (defaults 200 TPS × 300 s).
3. From t=60 s, `KILLS` rounds of `docker kill -s KILL` + `compose up --no-deps`,
   spaced by `--interval`.
4. After the simulator finishes: frozen-slice wait (T6.4 preconditions).
5. Full counts (no sample): simulator `accepted` vs ClickHouse `events FINAL`
   vs Redis `ZCARD(card:*)` and sum of `m:*:c` on `mfeat:*`.
6. Parity at threshold 1.0.

## Command

```bash
make exp-restart TARGET=both
# smoke
SKIP_SETUP=1 make exp-restart TARGET=online DURATION=90 KILLS=1 INTERVAL=30
```

Artifacts: `experiments/results/<UTC-date>-nfr5-restart-<target>/`.

## Reading the report

- `validity: VALID` only if `failed=0`, lost=0, duped=0, parity K4=1.0
- `http_503` is allowed (not counted in `accepted`)
- Kill table: resume time, rewind / dup deltas when metrics are scrapeable
