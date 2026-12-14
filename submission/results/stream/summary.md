# Streaming experiments — summary

Config: `{"window_seconds": 60, "grace_seconds": 10, "out_of_order_seconds": 0, "alert_threshold": 3}` (grace varies only in exp4). Input: `teaching_fixture()` — 17 deliveries, source order.
T0 = `2026-11-01T10:00:00+00:00`

**30/30 checks passed**

| experiment | check | expected | actual | pass |
|---|---|---|---|---|
| exp1 | same canonical_results in both modes | `true` | `true` | ✅ |
| exp1 | record: produced == consumed == 17 | `[17, 17]` | `[17, 17]` | ✅ |
| exp1 | microbatch: produced == consumed == 17 | `[17, 17]` | `[17, 17]` | ✅ |
| exp1 | microbatch: sum(batch_sizes) == consumed | `17` | `17` | ✅ |
| exp1 | checkpoint after all input | `16` | `16` | ✅ |
| exp2 | max_size: dominant flush reason | `"max_size"` | `"max_size"` | ✅ |
| exp2 | max_size: sum(batch_sizes) == consumed == 17 | `[17, 17]` | `[17, 17]` | ✅ |
| exp2 | max_wait: dominant flush reason | `"max_wait"` | `"max_wait"` | ✅ |
| exp2 | max_wait: sum(batch_sizes) == consumed == 17 | `[17, 17]` | `[17, 17]` | ✅ |
| exp2 | max_wait: partial batches (size < max) released by timer | `true` | `true` | ✅ |
| exp2 | final_drain: dominant flush reason | `"final_drain"` | `"final_drain"` | ✅ |
| exp2 | final_drain: sum(batch_sizes) == consumed == 17 | `[17, 17]` | `[17, 17]` | ✅ |
| exp3 | accepted revenue = 122.00 ILS | `12200` | `12200` | ✅ |
| exp3 | late revenue = 13.00 ILS | `1300` | `1300` | ✅ |
| exp3 | batch truth = 135.00 ILS | `13500` | `13500` | ✅ |
| exp3 | accepted + late == batch truth | `true` | `true` | ✅ |
| exp3 | manual: window [00:00,01:00) = order-a 1000 + order-c 1500 | `[2, 2500]` | `[2, 2500]` | ✅ |
| exp3 | manual: window [01:00,02:00) = order-b 2000 + order-d 3000 | `[2, 5000]` | `[2, 5000]` | ✅ |
| exp3 | boundary: order-boundary @60s -> late for window starting 60s (watermark 135s >= 130s) | `[60000, 135000]` | `[60000, 135000]` | ✅ |
| exp3 | late_events ids | `["order-late", "order-boundary"]` | `["order-late", "order-boundary"]` | ✅ |
| exp3 | dead letter: offset 11 (bad-money, amount_cents=19.9) | `[11]` | `[11]` | ✅ |
| exp3 | product 5: exactly one alert | `1` | `1` | ✅ |
| exp3 | product 5: 4th negative review counted in window | `4` | `4` | ✅ |
| exp4 | larger grace never increases late events | `true` | `true` | ✅ |
| exp4 | grace=120: no late events, everything accepted | `[0, 13500]` | `[0, 13500]` | ✅ |
| exp4 | accepted + late constant across grace values | `true` | `true` | ✅ |
| exp5 | duplicate event_id (order-a @offset 5) status | `"duplicate"` | `"duplicate"` | ✅ |
| exp5 | duplicate does not increase revenue | `4500` | `4500` | ✅ |
| exp5 | replay of committed offsets 0-16 after reopen -> all 'replayed' | `true` | `true` | ✅ |
| exp5 | durable state unchanged after replay | `true` | `true` | ✅ |
