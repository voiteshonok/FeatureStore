# Rebuild → parity (K5 / US-4.3)

validity: VALID

Pre-parity: validity=VALID K4=1.0

| run | events_read | duration_s | events/s | recovery_s | parity_post |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 1025299 | 291.032 | 3523.0 | 299.802 | 1.000000 |

K5 duration_s: median=291.032, min=291.032, max=291.032 (goal ≤ 300 s)

events_read covers requested EVENTS (1000000).

## Config snapshot

```json
{
  "bottleneck_note": null,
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
  "finished_at": "2026-12-13T13:01:14.598542+00:00",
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
  "k5_median_s": 291.032,
  "lookback_s": 86460,
  "merchants": 100,
  "parity_pre": "experiments/results/20261213-k5-rebuild/parity-pre",
  "runs": [
    {
      "duration_s": 291.032,
      "events_per_s": 3523.0,
      "events_read": 1025299,
      "fallback_source": "fallback",
      "feature_source_after_recovery": "online",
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
        "duration_s": 291.032,
        "end_offsets": {
          "0": 256078,
          "1": 255664,
          "2": 256916,
          "3": 256641
        },
        "events_per_s": 3523.0,
        "events_read": 1025299,
        "finished_at": "2026-12-13T13:00:46.801136+00:00",
        "generation": 1,
        "lookback_s": 86460,
        "per_partition": {
          "0": {
            "duration_s": 286.202,
            "read": 256078
          },
          "1": {
            "duration_s": 289.497,
            "read": 255664
          },
          "2": {
            "duration_s": 289.242,
            "read": 256916
          },
          "3": {
            "duration_s": 288.599,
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
        "started_at": "2026-12-13T12:55:55.769148+00:00"
      },
      "recovery_s": 299.801635586
    }
  ],
  "seed": 42,
  "skip_seed": true,
  "started_at": "2026-12-13T12:55:15.198634+00:00",
  "validity": "VALID"
}
```
