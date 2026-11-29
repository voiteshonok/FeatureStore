# Failure experiment — kafka / pause

validity: **VALID**

## Summary

- L RPS: **50** (from ladder 20261118; not a VALID F7 pack)
- Seed: `42`
- Fault duration: **20** s
- K3 (fault window): **0.0000%**
- K3 (all phases): **2.5424%**
- Time to first fallback/degraded: **3.700 s**
- Time to first fresh after heal: **0.494 s**
- Worker rebalances: **0**
- Rewind events: **0**

## k6

- HTTP requests: **1873**
- Failed rate: **0.0000%**
- Dropped iterations: **128**
- p99: **—**
- Non-fresh responses (feat_resp_non_fresh): **1476**
- Source online/fallback/none: 1850 / 23 / 0

## Prober (oracle)

- Samples: **118**
- HTTP 200: **118**
- Status legal: **118**
- Value match: **3**
- K3 ok: **3**

## Degradation journal (US-3.4)

- Journal unique request_id: **1572**
- Journal rows: **3144**
- k6 non-fresh: **1476**
- Expected (k6 + prober non-fresh): **1572**
- Match: **yes**
- Reasons: `{"no_data": 188, "redis_breaker_open": 30, "redis_timeout": 18, "writer_lag": 2908}`

## Phases

- **baseline** 1795814253→1795814263 (10s); prober k3=0.0000%; n=16
- **fault** 1795814263→1795814283 (20s); prober k3=0.0000%; n=76
- **recovery** 1795814284→1795814294 (10s); prober k3=11.5385%; n=26

