# Failure experiments summary (K3)

L = **50 RPS** (ladder 20261118; not a VALID F7 pack).

| Component | Fault | Validity | K3 (fault) | Detect s | Recover s | Rebalances | Journal match |
| --- | --- | --- | --- | --- | --- | --- | --- |
| redis | stop | VALID | 99.4660% | 0.006 | 1.294 | — | True |
| redis | pause | VALID | 41.1765% | 0.475 | 4.293 | 0.000 | True |
| redis | delay | missing | — | — | — | — | — |
| clickhouse | stop | VALID | 75.3086% | 0.017 | 1.428 | 0.000 | True |
| clickhouse | pause | VALID | 77.6119% | — | 0.409 | 0.000 | True |
| clickhouse | delay | missing | — | — | — | — | — |
| kafka | stop | VALID | 0.0000% | 1.010 | 0.419 | 0.000 | True |
| kafka | pause | VALID | 0.0000% | 3.700 | 0.494 | 0.000 | True |
| kafka | delay | missing | — | — | — | — | — |
| online-writer | stop | VALID | 60.0000% | 1.804 | 0.621 | 0.000 | False |
| online-writer | pause | VALID | 76.9231% | 4.026 | 0.415 | 1.000 | True |

## Cuts / skips

- redis/delay, clickhouse/delay, kafka/delay: cut — fast core matrix (10 min budget)
- Windows: baseline 10s / fault 20s / recovery 10s (redis-stop = formal 120/600/180, K3≥99%)
- Total wall time for 7 compact scenarios: ~8 min (SKIP_SETUP)
