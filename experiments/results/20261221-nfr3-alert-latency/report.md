# Alert latency (NFR-3 / US-5.1)

validity: VALID

NFR-3: PASS

t0 is the 202 on the 6th sequential payment of a card burst (`card_cnt_1m` crosses the `> 5` rule). t1 is the matching `card_velocity_burst` frame on the dashboard SSE stream.

| mode | n | misses | p50_s | p95_s | max_s | goal |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| idle | 1 | 0 | 0.077 | 0.077 | 0.077 | — |
| load | 1 | 0 | 4.340 | 4.340 | 4.340 | PASS |

Missed alerts (no SSE within timeout): idle=0, load=0.

Load p95 4.340 s ≤ 5 s goal.

## Config snapshot

```json
{
  "anomalies": false,
  "burst_count": 8,
  "card_index_start": 2000000,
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
  "finished_at": "2026-12-21T21:03:31.824725+00:00",
  "git_sha": "a872799cf8a1998ad2f519a8268b93bbceecb858",
  "host": {
    "cpu_count": 12,
    "hostname": "hp",
    "mem_total": "31962676 kB",
    "platform": "Linux-7.0.0-48-generic-x86_64-with-glibc2.43",
    "python": "3.13.13"
  },
  "images": [
    {
      "ContainerName": "infra-clickhouse-1",
      "Created": "2026-02-02T14:58:35.521903281Z",
      "ID": "sha256:b627d7a9bc0e0c1bac26cdbe9d2fc6316faa29c5d8a174f28f5abd57d0fa6ba2",
      "LastTagTime": "2026-11-07T14:37:35.367376022Z",
      "Platform": "linux/amd64",
      "Repository": "clickhouse/clickhouse-server",
      "Size": 206352754,
      "Tag": "25.3"
    },
    {
      "ContainerName": "infra-redis-1",
      "Created": "2026-11-24T04:38:07.041054102Z",
      "ID": "sha256:bb302517211721bf85ae3152b663c848a7cb36e79b02d69239ce20b5ddce95be",
      "LastTagTime": "2026-11-29T13:45:43.775581201Z",
      "Platform": "linux/amd64",
      "Repository": "redis",
      "Size": 52866809,
      "Tag": "8.2"
    },
    {
      "ContainerName": "infra-postgres-1",
      "Created": "2026-11-05T07:30:45.291083939Z",
      "ID": "sha256:ff87138949ad9a46f32ff23bd6852b52ce024a13dffe9b4087be98292cdd3b4f",
      "LastTagTime": "2026-11-07T14:37:28.033842536Z",
      "Platform": "linux/amd64",
      "Repository": "postgres",
      "Size": 161373073,
      "Tag": "17"
    },
    {
      "ContainerName": "infra-features-api-1",
      "Created": "2026-12-19T17:24:39.188927098+02:00",
      "ID": "sha256:ee729d0519c4125146380f4444405dbd5ab25e8279383730959004126929313e",
      "LastTagTime": "2026-12-20T09:38:03.196345286Z",
      "Platform": "linux/amd64",
      "Repository": "featurestore/features-api",
      "Size": 75982669,
      "Tag": "dev"
    },
    {
      "ContainerName": "infra-gateway-1",
      "Created": "2026-12-19T17:48:38.313652292+02:00",
      "ID": "sha256:f6251e61d08ca2f58e41ebf749e97835580a58fe1b8c263489466ff463573aa3",
      "LastTagTime": "2026-12-20T09:38:03.203335385Z",
      "Platform": "linux/amd64",
      "Repository": "featurestore/gateway",
      "Size": 58919789,
      "Tag": "dev"
    },
    {
      "ContainerName": "infra-features-offline-1",
      "Created": "2026-12-19T17:24:39.188927098+02:00",
      "ID": "sha256:b17a04c8065fddbaf21edd84af3ced6e7f3b09dc1c6b709800947305706f237a",
      "LastTagTime": "2026-12-20T09:38:03.212912558Z",
      "Platform": "linux/amd64",
      "Repository": "featurestore/features-offline",
      "Size": 75982528,
      "Tag": "dev"
    },
    {
      "ContainerName": "infra-baseline-api-1",
      "Created": "2026-12-19T17:48:38.721860875+02:00",
      "ID": "sha256:07f7d499a734e0ec08a00d1ddca9ee6e9b7ee15ebc535489ffb11ee83e198ab2",
      "LastTagTime": "2026-12-20T09:38:03.180500066Z",
      "Platform": "linux/amd64",
      "Repository": "featurestore/baseline-api",
      "Size": 58685679,
      "Tag": "dev"
    },
    {
      "ContainerName": "infra-kafka-1",
      "Created": "2024-10-26T22:22:16.402925795Z",
      "ID": "sha256:fbc7d7c428e3755cf36518d4976596002477e4c052d1f80b5b9eafd06d0fff2f",
      "LastTagTime": "2026-11-07T14:37:33.352279973Z",
      "Platform": "linux/amd64",
      "Repository": "apache/kafka",
      "Size": 217726768,
      "Tag": "3.9.0"
    },
    {
      "ContainerName": "infra-prometheus-1",
      "Created": "2026-11-05T15:43:10.325824601Z",
      "ID": "sha256:e04987641b57704f408e31f6373ba4138ecf27cb4a165d24aabb6c38fddd0f06",
      "LastTagTime": "2026-11-16T20:56:29.2109665Z",
      "Platform": "linux/amd64",
      "Repository": "prom/prometheus",
      "Size": 116090172,
      "Tag": "v3.16.0"
    },
    {
      "ContainerName": "infra-baseline-writer-1",
      "Created": "2026-12-19T17:48:38.721860875+02:00",
      "ID": "sha256:7afbf3683d2c5f3c8cb05d08d17a588806d1eebcbe17a8c678a59b290d0ccb42",
      "LastTagTime": "2026-12-20T09:38:03.201392422Z",
      "Platform": "linux/amd64",
      "Repository": "featurestore/baseline-writer",
      "Size": 58685537,
      "Tag": "dev"
    },
    {
      "ContainerName": "infra-ingestion-1",
      "Created": "2026-12-19T17:48:38.253556199+02:00",
      "ID": "sha256:c0437fd1a75efa09d8a6d3e3c8b117e6abd45a5a5c04673e3644779e5c7f413b",
      "LastTagTime": "2026-12-20T09:55:35.917167578Z",
      "Platform": "linux/amd64",
      "Repository": "featurestore/ingestion",
      "Size": 58686338,
      "Tag": "dev"
    },
    {
      "ContainerName": "infra-features-worker-1",
      "Created": "2026-12-19T17:24:39.188927098+02:00",
      "ID": "sha256:bdbb1aa6d09117fe1222c86ffbc9f149a250cb4ff32c0afbff45911dc5262ea3",
      "LastTagTime": "2026-12-20T09:38:03.208665725Z",
      "Platform": "linux/amd64",
      "Repository": "featurestore/features-worker",
      "Size": 75982527,
      "Tag": "dev"
    },
    {
      "ContainerName": "infra-detection-1",
      "Created": "2026-12-19T17:48:38.867366794+02:00",
      "ID": "sha256:1ed2b6ffff22be16a2c68d28a3005be92d2e5449ff57308dda4fd9cbc388d535",
      "LastTagTime": "2026-12-20T09:38:03.190638619Z",
      "Platform": "linux/amd64",
      "Repository": "featurestore/detection",
      "Size": 67633733,
      "Tag": "dev"
    },
    {
      "ContainerName": "infra-dashboard-1",
      "Created": "2026-12-19T17:49:25.448164457+02:00",
      "ID": "sha256:3f10d6f56b7adf64f604026ed5badc56807853fc1edeba4582aed1a55e231b41",
      "LastTagTime": "2026-12-20T09:38:04.487776235Z",
      "Platform": "linux/amd64",
      "Repository": "featurestore/dashboard",
      "Size": 21396041,
      "Tag": "dev"
    }
  ],
  "ingestion_url": "http://localhost:8000",
  "invalid_reasons": [],
  "load_generator": "localhost (sequential burst + compose simulator)",
  "miss_timeout_s": 30.0,
  "nfr3_goal_s": 5.0,
  "pause_s": 10.0,
  "repeats": 1,
  "samples": 2,
  "seed": 42,
  "started_at": "2026-12-21T21:03:18.693613+00:00",
  "stream_entry": "dashboard-nginx",
  "stream_url": "http://localhost:8081/api/v1/stream/alerts",
  "threshold_payment": 6,
  "tps": 200.0,
  "validity": "VALID"
}
```
