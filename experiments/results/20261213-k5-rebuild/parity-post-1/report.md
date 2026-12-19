# Online/offline parity (K4)

validity: VALID

K4 (entities fully matched): 1.000000
Pair match rate (entity, feature): 1.000000
Goal: ≥ 1.000

| feature | matched | compared | rate |
| --- | ---: | ---: | ---: |
| card_cnt_1h | 500 | 500 | 1.000000 |
| card_cnt_1m | 500 | 500 | 1.000000 |
| card_cnt_24h | 500 | 500 | 1.000000 |
| card_sum_1h | 500 | 500 | 1.000000 |
| card_sum_1m | 500 | 500 | 1.000000 |
| card_sum_24h | 500 | 500 | 1.000000 |
| merchant_cnt_24h | 100 | 100 | 1.000000 |
| merchant_decline_rate_24h | 100 | 100 | 1.000000 |

Entities compared: 600
Mismatches: 0

## First mismatches (up to 20)

None.

## Config snapshot

```json
{
  "end_offsets": {
    "0": 256078,
    "1": 255664,
    "2": 256916,
    "3": 256641
  },
  "events_final_count": 1015405,
  "git_sha": "36e073aca01d05ae82bf2149d5e44cc49ca46e9a",
  "hostname": "hp",
  "k4": 1.0,
  "label": "post-1",
  "offline_committed": {
    "0": 256078,
    "1": 255664,
    "2": 256916,
    "3": 256641
  },
  "pair_rate": 1.0,
  "sample": {
    "cards_available": 676550,
    "cards_requested": 500,
    "cards_sampled": 500,
    "merchants_available": 5000,
    "merchants_requested": 100,
    "merchants_sampled": 100
  },
  "seed": 42,
  "started_at": "2026-12-13T13:11:05.634842+00:00",
  "t_iso": "2026-12-13T13:11:17.287000+00:00",
  "t_ms": 1797167477287,
  "threshold": 1.0,
  "validity": "VALID",
  "watermarks": {
    "0": 256077,
    "1": 255663,
    "2": 256915,
    "3": 256640
  }
}
```
