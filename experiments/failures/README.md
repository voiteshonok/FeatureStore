# Failure experiments (T5.10 / K3)

Load **L = 50 RPS** (ladder 20261118; no VALID F7 pack yet).

## Windows

| Phase | Fast default | Formal T5.10 |
| --- | --- | --- |
| Baseline | 10 s | 120 s |
| Fault | 20 s | 600 s |
| Recovery | 10 s | 180 s |

`make exp-failures-all` ≈ **10 minutes** on a warm stand (`SKIP_SETUP=1`): core
stop/pause matrix, delay faults cut.

## Commands

```bash
SKIP_SETUP=1 make exp-failures-all
make exp-failure C=redis F=stop

# formal 10-minute fault
DURATION=600 BASELINE_S=120 RECOVERY_S=180 make exp-failure C=redis F=stop
```

A clean stand uses backfill seed `SEED` and live seed `SEED+1`, each with its
own `run-id`. After `make clean`, tokens are sampled from the current
`transactions.raw` log.

## Oracles

K3 compares each prober response to an oracle. Fresh and stale answers, and
fallback answers, use different oracles on purpose.

- **Fresh / stale** (`X-Feature-Source: online`): post-factum SQL over
  `featurestore.events FINAL`, same window definitions as K4
  (`experiments/parity/oracle_sql.py`). `T` is the prober wall clock, which is
  the API window clock (`serve()` uses server `now`, not request `ts`). ADR-005
  slack: a `count` / `sum` is correct when it lies between the oracle that
  drops events with `ingest_time > T − 2 s` and the oracle that keeps every
  event in the window; `decline_rate` must equal one of those two values.
  The low oracle also drops events ingested after the served `as_of`: Redis
  cannot hold them, and merchant `as_of` may trail `T` by more than 2 s while
  the feature is still `fresh` (`stale_after` 30 s).
- **Fallback** (`X-Feature-Source: fallback`): last `FeatureSnapshot` per
  entity from `features.updates`, ordered by `(event_time, ingest_time)`.
  ADR-023 keeps this path independent of ClickHouse. Comparing fallback to
  `argMax` in the same ClickHouse table would be tautological.

The SQL oracle waits until `offline_consumer_lag` is 0 so `events FINAL`
includes the probe window. Baseline value-match is the oracle control: a pack
with baseline value-match below 99% is `INVALID`.

The fault window ends when the runner starts heal. Probes during `docker
compose start` are tagged `heal`, not `fault`: Redis may already answer
`online`/`stale` while the container is coming back, and those statuses are
illegal for redis-stop only while the fault is still injected. k6 stays up
through heal and recovery. The load-validity gate still uses the planned
baseline + fault + recovery duration.

## Why the snapshot oracle failed on fresh values

The 20261127 pack (`experiments/results/20261127-failures/`) reported baseline
value-match from 0% to 21% while statuses were legal. Typical rows were exact
multiples: API `card_cnt_24h=4` vs snapshot `1`, `card_sum_24h=6908` vs `1727`.

A short clickhouse-stop reproduction on 2026-12-19 (same seed 42 for backfill
and live, old snapshot oracle) confirmed three facts.

1. **The store matched ClickHouse.** Merchant API values at probe time equalled
   `events FINAL` counts. Example: merchant `m769` had 6 events and the API
   returned `merchant_cnt_24h=6`; the snapshot oracle returned `1`. Merchant
   `m4065` had 7 events in the window and the API returned `7`; the snapshot
   oracle returned `3`. Card tokens in that run were reused from an old
   `experiments/load/tokens.json` and had **no** rows in `events FINAL`; the
   API correctly served card `default`. Live cards on the same stand told the
   seed story instead.

2. **Same seed replay is real.** Simulator cards and amounts depend only on
   `seed`; `event_id` also depends on `run-id`. Backfill `warm-fail` and live
   `live-clickhouse-stop` both used seed 42, so the live stream replayed the
   same cards and amounts with new ids. Several cards had **4** events and a
   single `amount_minor` (backfill payment + retry, then the live copy of
   both). Redis counts of 2 or 4 are the current window, not a double-apply
   bug. The 20261127 `4 vs 1` / `2 vs 1` ratios are the same pattern.

3. **The last snapshot by `(event_time, ingest_time)` is not the current
   window.** Merchant `m3554` snapshots were out of event-time order: a later
   `event_time` carried `merchant_cnt_24h=7` while an earlier event processed
   afterwards carried `8`. Redis and `events FINAL` had 8. Picking the
   snapshot with the greatest `event_time` therefore under-counts whenever
   events are applied out of order (backfill ingest lag, retries, seed
   replay). A 2 s oracle catch-up from the start of `features.updates` also
   leaves many entities on an early snapshot.

This is an oracle bug, not an online-store bug. K4 on a frozen stand
(`experiments/results/20261213-parity-stand/`) was VALID at 100%. Fresh values
must be checked against the SQL window; fallback stays on the Kafka snapshot.

The 20261127 pack is kept as the pre-fix measurement.

## Artifacts

`experiments/results/<UTC-date>-failures/<component>-<fault>/` — `config.json`,
`k6-gateway.json`, `prober.jsonl`, `statuses_per_second.csv`, `report.md`,
plus root `summary.md`. Redis-stop also writes `statuses_timeline.png`.
`report.md` splits K3 by status and by value; baseline value-match is the
oracle control. `prober.jsonl` records `oracle: sql` or `oracle: snapshot`.
