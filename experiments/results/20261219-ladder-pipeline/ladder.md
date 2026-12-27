# Read-path load ladder (direct :8001)

No backfill, simulator off. Isolates merchant HMGET read path.

After one Redis pipeline per `/v1/features` (watermarks, card zset, geo,
merchant Lua). Direct read, no simulator.

| Stage | 100 RPS p50 / p99 | 200 RPS p50 / p99 | 200 RPS fallback |
| --- | --- | --- | --- |
| baseline | 7.38 / 15.83 ms | 8.23 / 66.49 ms | 580 / 24,001 |
| uvloop + ASGI middleware | 6.07 / 15.09 ms | 6.39 / 308.47 ms | 1,526 / 23,947 |
| + one Redis pipeline | 5.34 / 8.88 ms | 5.16 / 13.82 ms | 1 / 24,000 |

K1 at 200 RPS: p99 13.82 ms meets ≤ 20 ms; p50 5.16 ms is still above ≤ 5 ms.

| RPS | p50 | p99 | errors | Redis ops/s | HMGET/s | Redis CPU | API CPU | lag max |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 100 | 5.34 ms | 8.88 ms | 0.000% | 17407.4 | n/a | 9.7% | 57.0% | 0.0 |
| 200 | 5.16 ms | 13.82 ms | 0.000% | 33976.9 | n/a | 17.0% | 96.7% | 0.0 |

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
