# Failure experiment — online-writer / pause

validity: **VALID**

## Summary

- L RPS: **50** (from ladder 20261118; not a VALID F7 pack)
- Seed: `42`
- Fault duration: **20** s
- K3 (fault window): **76.9231%**
- K3 (all phases): **72.9730%**
- Time to first fallback/degraded: **4.026 s**
- Time to first fresh after heal: **0.415 s**
- Worker rebalances: **1**
- Rewind events: **0**

## k6

- HTTP requests: **1870**
- Failed rate: **0.0000%**
- Dropped iterations: **131**
- p99: **—**
- Non-fresh responses (feat_resp_non_fresh): **1316**
- Source online/fallback/none: 1801 / 59 / 0

## Prober (oracle)

- Samples: **74**
- HTTP 200: **73**
- Status legal: **70**
- Value match: **56**
- K3 ok: **54**

## Degradation journal (US-3.4)

- Journal unique request_id: **1362**
- Journal rows: **2724**
- k6 non-fresh: **1316**
- Expected (k6 + prober non-fresh): **1362**
- Match: **yes**
- Reasons: `{"no_data": 184, "redis_breaker_open": 88, "redis_timeout": 36, "writer_lag": 2416}`

## Phases

- **baseline** 1795814389→1795814399 (10s); prober k3=0.0000%; n=11
- **fault** 1795814399→1795814419 (20s); prober k3=76.9231%; n=39
- **recovery** 1795814420→1795814430 (10s); prober k3=100.0000%; n=24

