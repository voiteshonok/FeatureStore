# Alert latency (NFR-3 / US-5.1)

Measures how long it takes for an operator to see a `card_velocity_burst` alert
after the payment that crosses the rule (`card_cnt_1m > 5`). Goal: **p95 ≤ 5 s**
under 200 TPS background load.

## Flow

1. Log in as the seeded viewer through dashboard nginx (`:8081`) and open
   `GET /api/v1/stream/alerts`, the same path the UI uses.
2. Repeat `REPEATS` times (default 20): sequential burst of 8 payments on a new
   card (`card_index` from 2_000_000). `t0` is the 202 on the 6th payment.
3. `t1` is the matching SSE `alert` (`op=created`). The stream masks
   `entity_id`; the pack stores only the first 12 hex chars of SHA-256 of the
   card token. PANs are never written.
4. Idle mode first, then the same repeats with the compose simulator at 200 TPS
   and anomalies off.

## Command

```bash
make exp-alert-latency
REPEATS=2 make exp-alert-latency
```

Needs `make secret` and a running stand (`make up`). Does not reset volumes.

## Reading the pack

- `report.md` — first line after the title: `validity: VALID|INVALID …`
- Table: p50 / p95 / max for idle and load vs the 5 s goal
- Missed alerts (no SSE within 30 s) as a separate line
- `samples.csv` — t0, t1, delta_s; `token_sha12` only
