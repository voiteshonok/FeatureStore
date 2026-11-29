# Failure experiment — redis / stop

validity: **VALID**

## Summary

- L RPS: **50** (from ladder 20261118; not a VALID F7 pack)
- Seed: `42`
- Fault duration: **600** s
- K3 (fault window): **99.4660%**
- K3 (all phases): **77.9116%**
- Time to first fallback/degraded: **0.006 s**
- Time to first fresh after heal: **1.294 s**
- Worker rebalances: **—**
- Rewind events: **—**

## k6

- HTTP requests: **44399**
- Failed rate: **0.0000%**
- Dropped iterations: **602**
- p99: **—**
- Non-fresh responses (feat_resp_non_fresh): **38547**
- Source online/fallback/none: 14712 / 29542 / 1

## Prober (oracle)

- Samples: **2241**
- HTTP 200: **2241**
- Status legal: **2241**
- Value match: **1746**
- K3 ok: **1746**

## Degradation journal (US-3.4)

- Journal unique request_id: **40191**
- Journal rows: **40191**
- k6 non-fresh: **38547**
- Expected (k6 + prober non-fresh): **40192**
- Match: **yes**
- Reasons: `{"both_stores_down": 2, "no_data": 1488, "redis_breaker_open": 56478, "redis_connection": 4084, "redis_timeout": 50, "writer_lag": 18280}`

## Phases

- **baseline** 1795812041→1795812161 (120s); prober k3=21.2121%; n=594
- **fault** 1795812161→1795812761 (600s); prober k3=99.4660%; n=749
- **recovery** 1795812764→1795812944 (180s); prober k3=97.4388%; n=898

