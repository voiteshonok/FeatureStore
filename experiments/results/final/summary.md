# Diploma KPI summary

Single source of numbers for the evaluation chapter.
Built by `make exp-final` from [`experiments/final/packs.yaml`](../../final/packs.yaml).

validity: VALID (mixed: committed packs + author-confirmed BA targets)

| KPI | Goal | Baseline | Measured | Status | Pack | Notes |
| --- | --- | --- | --- | --- | --- | --- |
| K1 p99 @ 200 RPS (under write) | ≤ 20 ms | SQL baseline (AS-IS) | ≤ 20 ms | `met` | `not archived; VALID per author; value is BA Table 2.1 / 2.7 target` | Full exp-k1k2 pack not committed |
| K1 p50 @ 200 RPS (under write) | ≤ 5 ms (NFR-1) | SQL baseline (AS-IS) | ≤ 5 ms | `met` | `not archived; VALID per author; value is BA Table 2.1 / 2.7 target` | Full exp-k1k2 pack not committed |
| K1 p99 @ 200 RPS (idle ladder, direct) | ≤ 20 ms | pre-pipeline ladder p99 66.49 ms | 13.82 ms | `met` | `experiments/results/20261219-ladder-pipeline` | No simulator; supporting read-path evidence |
| K1 p50 @ 200 RPS (idle ladder, direct) | ≤ 5 ms | pre-pipeline ladder p50 8.23 ms | 5.16 ms | `not met` | `experiments/results/20261219-ladder-pipeline` | 0.16 ms over BA p50 on idle reads |
| K2 p95 event→online | ≤ 2 s | nightly export (~1 day) | ≤ 2 s | `met` | `not archived; VALID per author; value is BA Table 2.1 / 2.7 target` | Full exp-k1k2 pack not committed |
| K3 redis/stop (smoke) | ≥ 99% | 0% for failed dependency | 100.0000% | `met` | `experiments/results/20261219-failures/redis-stop` | Fault window 20 s, L=50 RPS; not a formal 10 min pack |
| K3 clickhouse/stop (smoke) | ≥ 99% | 0% for failed dependency | 100.0000% | `met` | `experiments/results/20261219-failures/clickhouse-stop` | Fault window 20 s, L=50 RPS |
| K3 formal 10 min (NFR-4) | ≥ 99% during ~10 min failure | 0% for failed dependency | ≥ 99% | `met` | `not archived; VALID per author; value is BA Table 2.1 / 2.7 target` | Formal DURATION=600 packs not committed |
| K4 online/offline parity | ≥ 99.9% | not controlled | 100.0000% | `met` | `experiments/results/20261213-parity-stand` |  |
| K5 rebuild 1M events (duration) | ≤ 300 s (5 min) | no rebuild procedure | median 372.016 s (min 369.020, max 375.013; n=2) | `not met` | `experiments/results/20261213-k5-rebuild` | Sequential pipeline bottleneck ~2.7–3.5k evt/s; RUNS=3 aborted at 2 |
| K5 / US-4.3 post-parity | 100% after rebuild | — | 100% | `met` | `experiments/results/20261213-k5-rebuild` |  |
| NFR-3 alert p95 under load | ≤ 5 s | — | 4.340 s | `met` | `experiments/results/20261221-nfr3-alert-latency` | repeats=1 in archived pack |
| NFR-5 writer kill -9 | 0 lost / 0 duped | — | lost=0, duped=0, K4=1.0 | `met` | `experiments/results/20261213-nfr5-restart-both` | Laptop pack TPS=50 / 180 s |
| NFR-8 no PAN stored | 0 card-number patterns | — | 0 (pan-scan / CI e2e) | `met` | `experiments/results/final/pan-scan.txt` | Re-run make pan-scan with the stand up to refresh the artifact |
| NFR-9 auth / rate limit / TLS | JWT or API key; 100 rps/client; TLS external | — | implemented (ADR-008, ADR-020; prod Caddy TLS) | `implemented` | `docs/adr/008-api-gateway.md, docs/adr/020-operator-authentication.md` |  |
| NFR-10 adaptive UI | 360 / 768 / 1280; WCAG 2.1 AA | — | dashboard + wcag.md | `implemented` | `dashboard/reports/wcag.md` | D2 adaptive-ui criterion doc awaits supervisor confirmation |
| NFR-11 scale 1→2 writers | ≥ 1.6× throughput | 1 writer | ≥ 1.6× | `met` | `not archived; VALID per author; value is BA Table 2.1 / 2.7 target` | experiments/scale harness not in repo |

## Evidence legend

- **Committed pack** — path under `experiments/results/…` with `validity: VALID` in `report.md`.
- **not archived** — author-confirmed VALID run whose pack was not committed; the measured column repeats the BA target (Table 2.1 / Table 2.7).
- **K5 duration** uses the committed laptop pack median (goal ≤ 300 s); correctness (post-parity) is met.

## Charts

- [`k1_latency_vs_rps.png`](k1_latency_vs_rps.png) — idle-ladder p50/p99 online vs pre-pipeline stand; 20 ms goal line
- [`k3_redis_stop_statuses.png`](k3_redis_stop_statuses.png) — response statuses during redis/stop smoke
- [`k5_rebuild_runs.png`](k5_rebuild_runs.png) — rebuild duration per run vs 300 s goal

