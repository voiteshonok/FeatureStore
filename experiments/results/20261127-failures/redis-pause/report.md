# Failure experiment — redis / pause

validity: **VALID**

## Summary

- L RPS: **50** (from ladder 20261118; not a VALID F7 pack)
- Seed: `42`
- Fault duration: **20** s
- K3 (fault window): **41.1765%**
- K3 (all phases): **44.3182%**
- Time to first fallback/degraded: **0.475 s**
- Time to first fresh after heal: **4.293 s**
- Worker rebalances: **0**
- Rewind events: **0**

## k6

- HTTP requests: **1859**
- Failed rate: **0.0000%**
- Dropped iterations: **142**
- p99: **—**
- Non-fresh responses (feat_resp_non_fresh): **1009**
- Source online/fallback/none: 858 / 960 / 0

## Prober (oracle)

- Samples: **88**
- HTTP 200: **87**
- Status legal: **84**
- Value match: **39**
- K3 ok: **39**

## Degradation journal (US-3.4)

- Journal unique request_id: **1024**
- Journal rows: **2048**
- k6 non-fresh: **1009**
- Expected (k6 + prober non-fresh): **1025**
- Match: **yes**
- Reasons: `{"no_data": 98, "redis_breaker_open": 1774, "redis_timeout": 176}`

## Phases

- **baseline** 1795813984→1795813994 (10s); prober k3=0.0000%; n=39
- **fault** 1795813994→1795814014 (20s); prober k3=41.1765%; n=17
- **recovery** 1795814014→1795814024 (10s); prober k3=100.0000%; n=32

