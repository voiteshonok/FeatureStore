# Rebuild → parity (K5 / US-4.3)

validity: VALID

Pre-parity: validity=VALID K4=1.0

| run | events_read | duration_s | events/s | recovery_s | parity_post |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 1025299 | 375.013 | 2734.0 | 299.802 | 1.000000 |
| 2 | 1025299 | 369.020 | 2778.4 | — | 1.000000 |

K5 duration_s: median=372.016, min=369.020, max=375.013 (goal ≤ 300 s)

events_read covers requested EVENTS (1000000).

## Bottleneck

Median rebuild duration_s exceeded 300s on this stand (~2.7–3.5k evt/s sequential pipeline). First smoke run earlier hit 291s; repeat runs were slower. Partition-parallel rebuild left as follow-up if needed.

## Config snapshot

```json
{
  "abort_note": "RUNS=3 interrupted during rebuild-3; pack finalized from 2 completed runs",
  "aborted": true,
  "bottleneck_note": "Median rebuild duration_s exceeded 300s on this stand (~2.7\u20133.5k evt/s sequential pipeline). First smoke run earlier hit 291s; repeat runs were slower. Partition-parallel rebuild left as follow-up if needed.",
  "cards": 500,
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
  "events": 1000000,
  "finished_at": "2026-12-13T13:19:14.001289+00:00",
  "git_sha": "36e073aca01d05ae82bf2149d5e44cc49ca46e9a",
  "host": {
    "cpu_count": 12,
    "hostname": "hp",
    "mem_total": "31962676 kB",
    "platform": "Linux-7.0.0-48-generic-x86_64-with-glibc2.43",
    "python": "3.13.13"
  },
  "hours": 23.0,
  "invalid_reasons": [],
  "k5_goal_s": 300.0,
  "k5_median_s": 372.01649999999995,
  "lookback_s": 86460,
  "merchants": 100,
  "parity_pre": "experiments/results/20261213-k5-rebuild/parity-pre",
  "runs": [
    {
      "duration_s": 375.013,
      "events_per_s": 2734.0,
      "events_read": 1025299,
      "fallback_source": "fallback",
      "index": 1,
      "lookback_s": 86460,
      "parity_k4": 1.0,
      "parity_path": "experiments/results/20261213-k5-rebuild/parity-post-1",
      "parity_validity": "VALID",
      "rebuild_path": "experiments/results/20261213-k5-rebuild/rebuild-1.json",
      "rebuild_summary": {
        "applied": 1015405,
        "dup": 0,
        "dup_event": 9894,
        "duration_s": 375.013,
        "end_offsets": {
          "0": 256078,
          "1": 255664,
          "2": 256916,
          "3": 256641
        },
        "events_per_s": 2734.0,
        "events_read": 1025299,
        "finished_at": "2026-12-13T13:10:51.216109+00:00",
        "generation": 1,
        "lookback_s": 86460,
        "per_partition": {
          "0": {
            "duration_s": 369.685,
            "read": 256078
          },
          "1": {
            "duration_s": 372.299,
            "read": 255664
          },
          "2": {
            "duration_s": 369.428,
            "read": 256916
          },
          "3": {
            "duration_s": 373.151,
            "read": 256641
          }
        },
        "skipped": 0,
        "start_offsets": {
          "0": 0,
          "1": 0,
          "2": 0,
          "3": 0
        },
        "started_at": "2026-12-13T13:04:36.202970+00:00"
      },
      "recovery_s": 299.801635586
    },
    {
      "duration_s": 369.02,
      "events_per_s": 2778.4,
      "events_read": 1025299,
      "fallback_source": "fallback",
      "index": 2,
      "lookback_s": 86460,
      "parity_k4": 1.0,
      "parity_path": "experiments/results/20261213-k5-rebuild/parity-post-2",
      "parity_validity": "VALID",
      "rebuild_path": "experiments/results/20261213-k5-rebuild/rebuild-2.json",
      "rebuild_summary": {
        "applied": 1015407,
        "dup": 0,
        "dup_event": 9892,
        "duration_s": 369.02,
        "end_offsets": {
          "0": 256078,
          "1": 255664,
          "2": 256916,
          "3": 256641
        },
        "events_per_s": 2778.4,
        "events_read": 1025299,
        "finished_at": "2026-12-13T13:17:36.246674+00:00",
        "generation": 1,
        "lookback_s": 86460,
        "per_partition": {
          "0": {
            "duration_s": 367.774,
            "read": 256078
          },
          "1": {
            "duration_s": 361.824,
            "read": 255664
          },
          "2": {
            "duration_s": 359.026,
            "read": 256916
          },
          "3": {
            "duration_s": 363.66,
            "read": 256641
          }
        },
        "skipped": 0,
        "start_offsets": {
          "0": 0,
          "1": 0,
          "2": 0,
          "3": 0
        },
        "started_at": "2026-12-13T13:11:27.227165+00:00"
      },
      "recovery_s": null
    }
  ],
  "runs_completed": 2,
  "runs_requested": 3,
  "seed": 42,
  "skip_seed": true,
  "started_at": "2026-12-13T12:55:15.198634+00:00",
  "validity": "VALID"
}
```
