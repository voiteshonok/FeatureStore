# Read-path load ladder (direct :8001)

No backfill, simulator off. Isolates merchant HMGET read path.

After uvloop + httptools and a pure ASGI request-id middleware.
p50 improved; 200 RPS p99 got worse because more requests crossed the
50 ms Redis budget and fell back to ClickHouse (1,526 / 23,947).

| RPS | p50 | p99 | errors | Redis ops/s | HMGET/s | Redis CPU | API CPU | lag max |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 100 | 6.07 ms | 15.09 ms | 0.000% | 16226.1 | n/a | 12.7% | 64.4% | 0.0 |
| 200 | 6.39 ms | 308.47 ms | 0.000% | 30781.2 | n/a | 21.6% | 134.3% | 0.0 |

## Error classes

| RPS | 2xx_check_fail | 4xx | 429 | 503 | timeout | other |
|---:|---:|---:|---:|---:|---:|---:|
| 100 | 0 | 0 | 0 | 0 | 0 | 0 |
| 200 | 0 | 0 | 0 | 0 | 0 | 0 |

## Knee

- First bad step: **200 RPS** (p99=308.5ms ≫ 20ms).

## Host / Docker

- host CPUs: 12, mem: 31962680 kB
- docker CPUs: 12, mem: 32729784320
- hypothesis: merchant read path: ADR-016 two-level buckets (~23 hourly + ≤120 minute HMGET/req). Pre-ADR-016 baseline was 1440 HMGET/req.
