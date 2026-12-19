# Read-path load ladder (direct :8001)

No backfill, simulator off. Isolates merchant HMGET read path.

M1 baseline on the current stand (`FEATURES_API_WORKERS=4`, h11, stdlib JSON).
Profile: [`profile.svg`](profile.svg). One `/v1/features` issues about 175 Redis
commands: ~170 `HGET` (4 watermark fields + merchant Lua), one `EVALSHA`, one
`ZRANGEBYSCORE`, one `GET`, one `EXISTS`. Redis `EVALSHA` averaged 0.59 ms;
SLOWLOG was empty. Sequential p50 was ~9.7 ms, so most of the floor is Python
and the event loop, not Redis CPU (API CPU 168% at 200 RPS, Redis CPU 22%).
At 200 RPS, 580 / 24,001 responses were `fallback` after the 50 ms Redis
budget (ADR-023), which inflates p99.

| RPS | p50 | p99 | errors | Redis ops/s | HMGET/s | Redis CPU | API CPU | lag max |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 100 | 7.38 ms | 15.83 ms | 0.000% | n/a | n/a | 12.3% | 90.6% | 0.0 |
| 200 | 8.23 ms | 66.49 ms | 0.000% | n/a | n/a | 21.7% | 168.4% | 0.0 |

## Error classes

| RPS | 2xx_check_fail | 4xx | 429 | 503 | timeout | other |
|---:|---:|---:|---:|---:|---:|---:|
| 100 | 0 | 0 | 0 | 0 | 0 | 0 |
| 200 | 0 | 0 | 0 | 0 | 0 | 0 |

## Knee

- No knee within ladder (all steps below gates).

## Host / Docker

- host CPUs: 12, mem: 31962680 kB
- docker CPUs: 12, mem: 32729784320
- hypothesis: merchant read path: ADR-016 two-level buckets (~23 hourly + ≤120 minute HMGET/req). Pre-ADR-016 baseline was 1440 HMGET/req.
