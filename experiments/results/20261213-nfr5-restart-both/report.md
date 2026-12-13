# Writer restart under load (NFR-5)

validity: VALID

NFR-5: PASS

Simulator: accepted=8957 failed=0 http_503=0 duplicates=88

| accepted | ClickHouse | Redis cards | Redis merchants | lost | duped |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 8957 | 8957 | 8957 | 8957 | 0 | 0 |

Parity: validity=VALID K4=1.0

| kill | service | resume_s | rewind_delta | dup_delta | dup_event_delta |
| ---: | --- | ---: | ---: | ---: | ---: |
| 1 | features-worker | 0.018 | — | — | — |
| 1 | features-offline | 0.038 | — | — | — |
| 2 | features-worker | 0.009 | — | — | — |
| 2 | features-offline | 0.020 | — | — | — |
| 3 | features-worker | 0.014 | — | — | — |
| 3 | features-offline | 0.023 | — | — | — |

## Config snapshot

```json
{
  "container_memory_limits": {
    "baseline-api": "512m",
    "baseline-writer": "512m",
    "clickhouse": "4g",
    "dashboard": "256m",
    "detection": "512m",
    "features-api": "1g",
    "features-offline": "512m",
    "features-worker": "512m",
    "gateway": "512m",
    "ingestion": "512m",
    "kafka": "2g",
    "postgres": "8g",
    "prometheus": "512m",
    "redis": "3g"
  },
  "counts": {
    "accepted": 8957,
    "ch_duped": 0,
    "ch_lost": 0,
    "clickhouse_dup_gap": 0,
    "clickhouse_rows": 8957,
    "duped": 0,
    "lost": 0,
    "redis_card_duped": 0,
    "redis_card_lost": 0,
    "redis_card_members": 8957,
    "redis_merchant_duped": 0,
    "redis_merchant_lost": 0,
    "redis_merchant_minute_counts": 8957
  },
  "duration_s": 180.0,
  "finished_at": "2026-12-13T14:22:35.404695+00:00",
  "first_kill_s": 60.0,
  "git_sha": "64bb61cbe52b8565f6a94d1b7b5e62915e752184",
  "host": {
    "cpu_count": 12,
    "hostname": "hp",
    "mem_total": "31962676 kB",
    "platform": "Linux-7.0.0-48-generic-x86_64-with-glibc2.43",
    "python": "3.13.13"
  },
  "interval_s": 45.0,
  "invalid_reasons": [],
  "kills": 3,
  "parity_path": "experiments/results/20261213-nfr5-restart-both/parity",
  "recoveries": [
    {
      "dup_delta": null,
      "dup_event_delta": null,
      "kill_index": 1,
      "note": null,
      "resume_s": 0.018043736001345678,
      "rewind_delta": null,
      "service": "features-worker"
    },
    {
      "dup_delta": null,
      "dup_event_delta": null,
      "kill_index": 1,
      "note": null,
      "resume_s": 0.03822893500000646,
      "rewind_delta": null,
      "service": "features-offline"
    },
    {
      "dup_delta": null,
      "dup_event_delta": null,
      "kill_index": 2,
      "note": null,
      "resume_s": 0.008863758001098176,
      "rewind_delta": null,
      "service": "features-worker"
    },
    {
      "dup_delta": null,
      "dup_event_delta": null,
      "kill_index": 2,
      "note": null,
      "resume_s": 0.020176036001430475,
      "rewind_delta": null,
      "service": "features-offline"
    },
    {
      "dup_delta": null,
      "dup_event_delta": null,
      "kill_index": 3,
      "note": null,
      "resume_s": 0.013673702000232879,
      "rewind_delta": null,
      "service": "features-worker"
    },
    {
      "dup_delta": null,
      "dup_event_delta": null,
      "kill_index": 3,
      "note": null,
      "resume_s": 0.023054366998621845,
      "rewind_delta": null,
      "service": "features-offline"
    }
  ],
  "seed": 42,
  "simulator": {
    "accepted": 8957,
    "duplicates": 88,
    "elapsed_s": 180.01661546099967,
    "failed": 0,
    "generated": 9045,
    "http_503": 0,
    "sent": 9045
  },
  "skip_setup": false,
  "started_at": "2026-12-13T14:17:06.700841+00:00",
  "target": "both",
  "tps": 50.0,
  "validity": "VALID"
}
```
