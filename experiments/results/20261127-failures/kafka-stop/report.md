# Failure experiment — kafka / stop

validity: **VALID**

## Summary

- L RPS: **50** (from ladder 20261118; not a VALID F7 pack)
- Seed: `42`
- Fault duration: **20** s
- K3 (fault window): **0.0000%**
- K3 (all phases): **0.0000%**
- Time to first fallback/degraded: **1.010 s**
- Time to first fresh after heal: **0.419 s**
- Worker rebalances: **0**
- Rewind events: **0**

## k6

- HTTP requests: **1935**
- Failed rate: **0.0000%**
- Dropped iterations: **65**
- p99: **—**
- Non-fresh responses (feat_resp_non_fresh): **1675**
- Source online/fallback/none: 1934 / 1 / 0

## Prober (oracle)

- Samples: **107**
- HTTP 200: **106**
- Status legal: **106**
- Value match: **0**
- K3 ok: **0**

## Degradation journal (US-3.4)

- Journal unique request_id: **1766**
- Journal rows: **3532**
- k6 non-fresh: **1675**
- Expected (k6 + prober non-fresh): **1766**
- Match: **yes**
- Reasons: `{"no_data": 202, "redis_timeout": 2, "writer_lag": 3328}`

## Phases

- **baseline** 1795814184→1795814194 (10s); prober k3=0.0000%; n=20
- **fault** 1795814194→1795814214 (20s); prober k3=0.0000%; n=55
- **recovery** 1795814220→1795814230 (10s); prober k3=0.0000%; n=32

