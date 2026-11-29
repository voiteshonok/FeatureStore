# Failure experiment — clickhouse / pause

validity: **VALID**

## Summary

- L RPS: **50** (from ladder 20261118; not a VALID F7 pack)
- Seed: `42`
- Fault duration: **20** s
- K3 (fault window): **77.6119%**
- K3 (all phases): **74.4526%**
- Time to first fallback/degraded: **—**
- Time to first fresh after heal: **0.409 s**
- Worker rebalances: **0**
- Rewind events: **0**

## k6

- HTTP requests: **1955**
- Failed rate: **0.0000%**
- Dropped iterations: **45**
- p99: **—**
- Non-fresh responses (feat_resp_non_fresh): **198**
- Source online/fallback/none: 1955 / 0 / 0

## Prober (oracle)

- Samples: **137**
- HTTP 200: **137**
- Status legal: **137**
- Value match: **102**
- K3 ok: **102**

## Degradation journal (US-3.4)

- Journal unique request_id: **199**
- Journal rows: **398**
- k6 non-fresh: **198**
- Expected (k6 + prober non-fresh): **199**
- Match: **yes**
- Reasons: `{"no_data": 210, "writer_lag": 188}`

## Phases

- **baseline** 1795814119→1795814129 (10s); prober k3=0.0000%; n=20
- **fault** 1795814129→1795814150 (20s); prober k3=77.6119%; n=67
- **recovery** 1795814150→1795814160 (10s); prober k3=100.0000%; n=50

