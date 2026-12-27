# Failure experiments summary (K3)

L = **50 RPS** (ladder 20261118; not a VALID F7 pack).

| Component | Fault | Validity | K3 (fault) | K3 status | K3 values | Baseline value-match | Detect s | Recover s | Rebalances | Journal match |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| redis | stop | VALID | 100.0000% | 100.0000% | 100.0000% | 100.0000% | 1.424 | 2.254 | 0.000 | False |
| redis | pause | missing | — | — | — | — | — | — | — | — |
| redis | delay | missing | — | — | — | — | — | — | — | — |
| clickhouse | stop | VALID | 100.0000% | 100.0000% | 100.0000% | 100.0000% | — | 0.206 | 0.000 | True |
| clickhouse | pause | missing | — | — | — | — | — | — | — | — |
| clickhouse | delay | missing | — | — | — | — | — | — | — | — |
| kafka | stop | missing | — | — | — | — | — | — | — | — |
| kafka | pause | missing | — | — | — | — | — | — | — | — |
| kafka | delay | missing | — | — | — | — | — | — | — | — |
| online-writer | stop | missing | — | — | — | — | — | — | — | — |
| online-writer | pause | missing | — | — | — | — | — | — | — | — |
