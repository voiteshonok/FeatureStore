# Online/offline parity (K4)

validity: VALID

K4 (entities fully matched): 1.000000
Pair match rate (entity, feature): 1.000000
Goal: ≥ 1.000

| feature | matched | compared | rate |
| --- | ---: | ---: | ---: |
| card_cnt_1h | 2000 | 2000 | 1.000000 |
| card_cnt_1m | 2000 | 2000 | 1.000000 |
| card_cnt_24h | 2000 | 2000 | 1.000000 |
| card_sum_1h | 2000 | 2000 | 1.000000 |
| card_sum_1m | 2000 | 2000 | 1.000000 |
| card_sum_24h | 2000 | 2000 | 1.000000 |
| merchant_cnt_24h | 500 | 500 | 1.000000 |
| merchant_decline_rate_24h | 500 | 500 | 1.000000 |

Entities compared: 2500
Mismatches: 0

## First mismatches (up to 20)

None.

## Config snapshot

```json
{
  "end_offsets": {
    "0": 2206,
    "1": 2292,
    "2": 2172,
    "3": 2287
  },
  "events_final_count": 8957,
  "git_sha": "64bb61cbe52b8565f6a94d1b7b5e62915e752184",
  "hostname": "hp",
  "k4": 1.0,
  "label": "restart-both",
  "offline_committed": {
    "0": 2206,
    "1": 2292,
    "2": 2172,
    "3": 2287
  },
  "pair_rate": 1.0,
  "sample": {
    "cards_available": 8788,
    "cards_requested": 2000,
    "cards_sampled": 2000,
    "merchants_available": 4189,
    "merchants_requested": 500,
    "merchants_sampled": 500
  },
  "seed": 42,
  "started_at": "2026-12-13T14:22:22.124272+00:00",
  "t_iso": "2026-12-13T14:22:33.784000+00:00",
  "t_ms": 1797171753784,
  "threshold": 1.0,
  "validity": "VALID",
  "watermarks": {
    "0": 2205,
    "1": 2291,
    "2": 2171,
    "3": 2286
  }
}
```
