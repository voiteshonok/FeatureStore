# Failure experiment — online-writer / stop

validity: **VALID**

## Summary

- L RPS: **50** (from ladder 20261118; not a VALID F7 pack)
- Seed: `42`
- Fault duration: **20** s
- K3 (fault window): **60.0000%**
- K3 (all phases): **58.6420%**
- Time to first fallback/degraded: **1.804 s**
- Time to first fresh after heal: **0.621 s**
- Worker rebalances: **0**
- Rewind events: **0**

## k6

- HTTP requests: **1954**
- Failed rate: **0.0000%**
- Dropped iterations: **46**
- p99: **—**
- Non-fresh responses (feat_resp_non_fresh): **1492**
- Source online/fallback/none: 1753 / 6 / 0

## Prober (oracle)

- Samples: **162**
- HTTP 200: **159**
- Status legal: **159**
- Value match: **95**
- K3 ok: **95**

## Degradation journal (US-3.4)

- Journal unique request_id: **1614**
- Journal rows: **3228**
- k6 non-fresh: **1492**
- Expected (k6 + prober non-fresh): **1617**
- Match: **no**
- Reasons: `{"no_data": 148, "redis_timeout": 12, "writer_lag": 3068}`

## Phases

- **baseline** 1795814318→1795814328 (10s); prober k3=0.0000%; n=22
- **fault** 1795814329→1795814349 (20s); prober k3=60.0000%; n=110
- **recovery** 1795814354→1795814364 (10s); prober k3=96.6667%; n=30

