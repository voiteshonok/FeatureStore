# Failure experiment — clickhouse / stop

validity: **VALID**

## Summary

- L RPS: **50** (from ladder 20261118; not a VALID F7 pack)
- Seed: `42`
- Fault duration: **20** s
- K3 (fault window): **75.3086%**
- K3 (all phases): **60.0000%**
- Time to first fallback/degraded: **0.017 s**
- Time to first fresh after heal: **1.428 s**
- Worker rebalances: **0**
- Rewind events: **0**

## k6

- HTTP requests: **1980**
- Failed rate: **0.0000%**
- Dropped iterations: **20**
- p99: **—**
- Non-fresh responses (feat_resp_non_fresh): **173**
- Source online/fallback/none: 1915 / 22 / 43

## Prober (oracle)

- Samples: **175**
- HTTP 200: **175**
- Status legal: **172**
- Value match: **105**
- K3 ok: **105**

## Degradation journal (US-3.4)

- Journal unique request_id: **180**
- Journal rows: **360**
- k6 non-fresh: **173**
- Expected (k6 + prober non-fresh): **180**
- Match: **yes**
- Reasons: `{"both_stores_down": 92, "no_data": 216, "redis_breaker_open": 52}`

## Phases

- **baseline** 1795814048→1795814058 (10s); prober k3=0.0000%; n=49
- **fault** 1795814059→1795814079 (20s); prober k3=75.3086%; n=81
- **recovery** 1795814084→1795814094 (10s); prober k3=97.7778%; n=45

