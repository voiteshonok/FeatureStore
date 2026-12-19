# Online/offline parity (K4)

validity: VALID

K4 (entities fully matched): 1.000000
Pair match rate (entity, feature): 1.000000
Goal: ≥ 0.999

| feature | matched | compared | rate |
| --- | ---: | ---: | ---: |
| card_cnt_1h | 8000 | 8000 | 1.000000 |
| card_cnt_1m | 8000 | 8000 | 1.000000 |
| card_cnt_24h | 8000 | 8000 | 1.000000 |
| card_sum_1h | 8000 | 8000 | 1.000000 |
| card_sum_1m | 8000 | 8000 | 1.000000 |
| card_sum_24h | 8000 | 8000 | 1.000000 |
| merchant_cnt_24h | 2000 | 2000 | 1.000000 |
| merchant_decline_rate_24h | 2000 | 2000 | 1.000000 |

Entities compared: 10000
Mismatches: 0

## First mismatches (up to 20)

None.

## Config snapshot

```json
{
  "end_offsets": {
    "0": 41712,
    "1": 42148,
    "2": 42098,
    "3": 42193
  },
  "events_final_count": 166869,
  "git_sha": "ddad72750a5f90a18f2c6ec468e43a3ed0daab2b",
  "hostname": "hp",
  "k4": 1.0,
  "label": "stand",
  "offline_committed": {
    "0": 41712,
    "1": 42148,
    "2": 42098,
    "3": 42193
  },
  "pair_rate": 1.0,
  "sample": {
    "cards_available": 19782,
    "cards_requested": 8000,
    "cards_sampled": 8000,
    "merchants_available": 4904,
    "merchants_requested": 2000,
    "merchants_sampled": 2000
  },
  "seed": 42,
  "started_at": "2026-12-13T12:02:46.202807+00:00",
  "t_iso": "2026-12-13T12:02:57.887000+00:00",
  "t_ms": 1797163377887,
  "threshold": 0.999,
  "validity": "VALID",
  "watermarks": {
    "0": 41711,
    "1": 42147,
    "2": 42097,
    "3": 42192
  }
}
```
