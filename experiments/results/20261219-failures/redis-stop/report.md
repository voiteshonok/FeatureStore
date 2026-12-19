# Failure experiment — redis / stop

validity: **VALID**

## Summary

- L RPS: **50** (from ladder 20261118; not a VALID F7 pack)
- Seed: `42` (backfill `42`, live `43`)
- Run ids: backfill `warm-fail-42`, live `live-redis-stop-42`
- Fault duration: **20** s
- K3 (fault window): **100.0000%**
- K3 status (fault): **100.0000%**
- K3 values (fault): **100.0000%**
- Baseline value-match (oracle control): **100.0000%**
- K3 (all phases): **96.6102%**
- Time to first fallback/degraded: **1.424 s**
- Time to first fresh after heal: **2.254 s**
- Worker rebalances: **0**
- Rewind events: **0**

## k6

- HTTP requests: **1971**
- Failed rate: **0.0000%**
- Dropped iterations: **276**
- p99: **5830.31 ms**
- Non-fresh responses (feat_resp_non_fresh): **1309**
- Source online/fallback/none: 571 / 1130 / 39

## Prober (oracle)

- Samples: **59**
- HTTP 200: **57**
- Status legal: **57**
- Value match: **57**
- K3 ok: **57**
- Oracle counts: `{"snapshot": 16, "sql": 41, "unknown": 2}`
- Fresh/stale probes use the ClickHouse SQL oracle; fallback probes use the last `features.updates` snapshot.

## Degradation journal (US-3.4)

- Journal unique request_id: **1327**
- Journal rows: **2654**
- k6 non-fresh: **1309**
- Expected (k6 + prober non-fresh): **1330**
- Match: **no**
- Reasons: `{"both_stores_down": 78, "no_data": 60, "redis_breaker_open": 2028, "redis_connection": 136, "redis_timeout": 126, "writer_lag": 226}`

## Phases

- **baseline** 1797689410→1797689420 (10s); prober k3=100.0000%; status=100.0000%; value=100.0000%; n=38
- **fault** 1797689420→1797689440 (20s); prober k3=100.0000%; status=100.0000%; value=100.0000%; n=11
- **heal** 1797689440→1797689447 (6s); prober k3=75.0000%; status=75.0000%; value=75.0000%; n=4
- **recovery** 1797689447→1797689457 (10s); prober k3=83.3333%; status=83.3333%; value=83.3333%; n=6

