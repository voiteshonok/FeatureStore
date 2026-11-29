# Failure experiments (T5.10 / K3)

Load **L = 50 RPS** (ladder 20261118; no VALID F7 pack yet).

## Windows

| Phase | Fast default | Formal T5.10 |
| --- | --- | --- |
| Baseline | 10 s | 120 s |
| Fault | 20 s | 600 s |
| Recovery | 10 s | 180 s |

`make exp-failures-all` ≈ **10 minutes** on a warm stand (`SKIP_SETUP=1`): core
stop/pause matrix, delay faults cut.

## Commands

```bash
SKIP_SETUP=1 make exp-failures-all
make exp-failure C=redis F=stop

# formal 10-minute fault
DURATION=600 BASELINE_S=120 RECOVERY_S=180 make exp-failure C=redis F=stop
```

## Artifacts

`experiments/results/<UTC-date>-failures/<component>-<fault>/` — `config.json`,
`k6-gateway.json`, `prober.jsonl`, `statuses_per_second.csv`, `report.md`,
plus root `summary.md`. Redis-stop also writes `statuses_timeline.png`.
