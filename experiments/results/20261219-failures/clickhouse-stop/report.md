# Failure experiment — clickhouse / stop

validity: **VALID**

## Summary

- L RPS: **50** (from ladder 20261118; not a VALID F7 pack)
- Seed: `42` (backfill `42`, live `43`)
- Run ids: backfill `warm-fail-42`, live `live-clickhouse-stop-42`
- Fault duration: **20** s
- K3 (fault window): **100.0000%**
- K3 status (fault): **100.0000%**
- K3 values (fault): **100.0000%**
- Baseline value-match (oracle control): **100.0000%**
- K3 (all phases): **100.0000%**
- Time to first fallback/degraded: **—**
- Time to first fresh after heal: **0.206 s**
- Worker rebalances: **0**
- Rewind events: **0**

## k6

- HTTP requests: **1992**
- Failed rate: **0.0000%**
- Dropped iterations: **9**
- p99: **—**
- Non-fresh responses (feat_resp_non_fresh): **98**
- Source online/fallback/none: 1987 / 1 / 4

## Prober (oracle)

- Samples: **229**
- HTTP 200: **229**
- Status legal: **229**
- Value match: **229**
- K3 ok: **229**
- Oracle counts: `{"sql": 229}`
- Fresh/stale probes use the ClickHouse SQL oracle; fallback probes use the last `features.updates` snapshot.

## Degradation journal (US-3.4)

- Journal unique request_id: **98**
- Journal rows: **196**
- k6 non-fresh: **98**
- Expected (k6 + prober non-fresh): **98**
- Match: **yes**
- Reasons: `{"both_stores_down": 8, "no_data": 186, "redis_timeout": 2}`

## Phases

- **baseline** 1797687184→1797687194 (10s); prober k3=100.0000%; status=100.0000%; value=100.0000%; n=47
- **fault** 1797687194→1797687220 (26s); prober k3=100.0000%; status=100.0000%; value=100.0000%; n=132
- **recovery** 1797687226→1797687236 (10s); prober k3=100.0000%; status=100.0000%; value=100.0000%; n=50

