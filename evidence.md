# Evidence

## 1. Run settings

| Setting | Value |
| --- | --- |
| catalog | workspace |
| schema | default |
| prefix | stock_hw1 |
| symbols | AAPL,MSFT,NVDA |
| start | 2024-01-02 |
| end (exclusive) | 2026-01-01 |
| Bronze `batch_id` | ff4bbf093806de91b422987444fbfcf302da0a5c376345f08f0fa323a62c1007 |
| inject_bad_bar / run_storage_lab | no |

## 2. Pipeline output

**Bronze:** {'batch_id': 'ff4bbf093806de91b422987444fbfcf302da0a5c376345f08f0fa323a62c1007', 'snapshots': 3}

**Silver:** {'batch_id': 'ff4bbf093806de91b422987444fbfcf302da0a5c376345f08f0fa323a62c1007', 'accepted_rows': 1506, 'rejected_rows': {}, 'warnings': {'zero_volume': 0}}

**Gold:** {'monthly_rows': 72, 'observed_sessions': 1506, 'crossover_events': 10}

## 3. Live run: published tables and replay

### Bronze snapshots for this batch

| batch_id | symbol | requested_from | requested_to_exclusive | fetched_at | bars_in_payload |
| --- | --- | --- | --- | --- | --- |
| ff4bbf093806de91b422987444fbfcf302da0a5c376345f08f0fa323a62c1007 | AAPL | 2024-01-02 | 2026-01-01 | 2026-12-29T19:24:07.914705+00:00 | 502 |
| ff4bbf093806de91b422987444fbfcf302da0a5c376345f08f0fa323a62c1007 | MSFT | 2024-01-02 | 2026-01-01 | 2026-12-29T19:24:07.914705+00:00 | 502 |
| ff4bbf093806de91b422987444fbfcf302da0a5c376345f08f0fa323a62c1007 | NVDA | 2024-01-02 | 2026-01-01 | 2026-12-29T19:24:07.914705+00:00 | 502 |

Accepted bars from batch `ff4bbf093806de91b422987444fbfcf302da0a5c376345f08f0fa323a62c1007` missing from Silver: **0** (checked 1506 bars, all columns).

### Accepted daily bars per ticker in Silver

| symbol | accepted_bars | first_date | last_date |
| --- | --- | --- | --- |
| AAPL | 502 | 2024-01-02 | 2025-12-31 |
| MSFT | 502 | 2024-01-02 | 2025-12-31 |
| NVDA | 502 | 2024-01-02 | 2025-12-31 |

### Sample Silver rows

| symbol | bar_date | close | volume |
| --- | --- | --- | --- |
| AAPL | 2025-12-29 | 273.760009765625 | 23715200.0 |
| AAPL | 2025-12-30 | 273.0799865722656 | 22139600.0 |
| AAPL | 2025-12-31 | 271.8599853515625 | 27293600.0 |
| MSFT | 2025-12-29 | 487.1000061035156 | 10893400.0 |
| MSFT | 2025-12-30 | 487.4800109863281 | 13944500.0 |
| MSFT | 2025-12-31 | 483.6199951171875 | 15601600.0 |
| NVDA | 2025-12-29 | 188.22000122070312 | 120006100.0 |
| NVDA | 2025-12-30 | 187.5399932861328 | 97687300.0 |
| NVDA | 2025-12-31 | 186.5 | 120100500.0 |

### Quarantine counts by reason for this batch

No rows.

### Gold and Silver for AAPL, 2024-10

| symbol | bar_month | gold_sessions | silver_sessions | gold_volume | silver_volume |
| --- | --- | --- | --- | --- | --- |
| AAPL | 2024-10-01 | 23 | 23 | 930736000 | 930736000 |

### Published crossover events

| source | symbol | bar_interval | bar_date | sma_50 | sma_200 | signal_type |
| --- | --- | --- | --- | --- | --- | --- |
| yahoo | AAPL | 1d | 2025-04-07 | 228.19400024414074 | 228.84185005187996 | death_cross |
| yahoo | AAPL | 1d | 2025-09-15 | 221.58879974365237 | 221.55184997558598 | golden_cross |
| yahoo | MSFT | 1d | 2024-11-01 | 420.687401123047 | 420.82829971313487 | death_cross |
| yahoo | MSFT | 1d | 2024-11-13 | 421.70720092773445 | 421.4810997009278 | golden_cross |
| yahoo | MSFT | 1d | 2024-11-25 | 421.6594006347657 | 421.816900177002 | death_cross |
| yahoo | MSFT | 1d | 2024-12-13 | 423.99340026855475 | 423.7687498474122 | golden_cross |
| yahoo | MSFT | 1d | 2025-02-25 | 425.6991992187501 | 426.21489974975594 | death_cross |
| yahoo | MSFT | 1d | 2025-06-10 | 419.9936010742189 | 418.6627500915528 | golden_cross |
| yahoo | NVDA | 1d | 2025-03-20 | 127.38660003662112 | 127.7496147155762 | death_cross |
| yahoo | NVDA | 1d | 2025-06-27 | 129.5612004089356 | 129.20354984283446 | golden_cross |

### First live example of each signal, with previous and current SMAs

| signal_type | symbol | bar_date | session_number | prev_sma_50 | prev_sma_200 | sma_50 | sma_200 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| death_cross | MSFT | 2024-11-01 | 212 | 420.7910009765626 | 420.74579971313483 | 420.687401123047 | 420.82829971313487 |
| golden_cross | MSFT | 2024-11-13 | 220 | 421.3812005615235 | 421.3980496215821 | 421.70720092773445 | 421.4810997009278 |

### Which sessions emitted events

| situation | sessions | events |
| --- | --- | --- |
| crossed or touched | 10 | 10 |
| strictly on the same side | 896 | 0 |
| warm-up (sessions 1-200) | 600 | 0 |

### Before and after replay

| Check | Rows before | Rows after | Contents identical |
| --- | --- | --- | --- |
| Bronze snapshots and fetch times | 3 | 3 | True |
| Silver rows | 1506 | 1506 | True |
| Batch quarantine rows by reason | 0 | 0 | True |
| Monthly Gold rows | 72 | 72 | True |
| Crossover rows | 10 | 10 | True |

Duplicate bar keys in Silver after replay: **0**

Silver returned `{"batch_id": "ff4bbf093806de91b422987444fbfcf302da0a5c376345f08f0fa323a62c1007", "accepted_rows": 1506, "rejected_rows": {}, "warnings": {"zero_volume": 0}}`

Gold returned `{"monthly_rows": 72, "observed_sessions": 1506, "crossover_events": 10}`

## 4. Inline Spark checks

Source: `05_inline_checks.py`. All rows are made up and separate from the live tables. The notebook calls the same
`bar_logic.py` functions as Silver and Gold. 

### Silver rules

| symbol | raw_date | weekday | volume | close | outcome |
| --- | --- | --- | --- | --- | --- |
| AAPL | 2025-02-01 | Sat | 1200.5 | 101.0 | weekend_session |
| AAPL | 2025-02-02 | Sun | 1200.0 | 101.0 | weekend_session |
| AAPL | 2025-02-03 | Mon | 1200.5 | 101.0 | fractional_volume |
| AAPL | 2025-02-04 | Tue | 0.0 | 101.0 | ACCEPTED |
| AAPL | 2025-02-05 | Wed | 1200.0 | 101.0 | ACCEPTED |
| MSFT | 2025-02-01 | Sat | -1.0 | 101.0 | invalid_ohlcv |
| MSFT | 2025-02-03 | Mon | 500.0 | 101.0 | conflicting_bar_key |
| MSFT | 2025-02-03 | Mon | 600.0 | 101.0 | conflicting_bar_key |
| MSFT | 2025-02-04 | Tue | 500.0 | 101.0 | ACCEPTED |
| MSFT | 2025-02-04 | Tue | 500.5 | 101.0 | fractional_volume |
| MSFT | 2025-02-05 | Wed | 0.0 | 101.0 | conflicting_bar_key |
| MSFT | 2025-02-05 | Wed | 0.0 | 102.0 | conflicting_bar_key |

**PASS:** each rejected row has the expected single reason.

### Zero-volume bar in the monthly rollup

**Zero-volume warning count**

| warning | warning_count |
| --- | --- |
| zero_volume | 1 |

**PASS:** one zero_volume warning, and a count of 0 is still reported when there are none.

**Monthly rollup: zero-volume AAPL bar alone**

| symbol | bar_month | observed_sessions | total_volume |
| --- | --- | --- | --- |
| AAPL | 2025-02-01 | 1 | 0.0 |

**Monthly rollup: both accepted AAPL bars**

| symbol | bar_month | observed_sessions | total_volume |
| --- | --- | --- | --- |
| AAPL | 2025-02-01 | 2 | 1200.0 |

**PASS:** the zero-volume bar adds one session and zero volume.

### Crossovers

**Crossover checks (sessions 200 onwards)**

| symbol | session_number | bar_date | close | prev_sma_50 | prev_sma_200 | sma_50 | sma_200 | signal_type |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| DEATH | 200 | 2024-10-04 | 100.0 | 100.0 | NULL | 100.0 | 100.0 | NULL |
| DEATH | 201 | 2024-10-07 | 90.0 | 100.0 | 100.0 | 99.8 | 99.95 | death_cross |
| DEATH | 202 | 2024-10-08 | 90.0 | 99.8 | 99.95 | 99.6 | 99.9 | NULL |
| DEATH | 203 | 2024-10-09 | 90.0 | 99.6 | 99.9 | 99.4 | 99.85 | NULL |
| FLAT | 200 | 2024-10-04 | 100.1 | 100.1 | NULL | 100.1 | 100.1 | NULL |
| FLAT | 201 | 2024-10-07 | 100.1 | 100.1 | 100.1 | 100.1 | 100.1 | NULL |
| FLAT | 202 | 2024-10-08 | 100.1 | 100.1 | 100.1 | 100.1 | 100.1 | NULL |
| FLAT | 203 | 2024-10-09 | 100.1 | 100.1 | 100.1 | 100.1 | 100.1 | NULL |
| FLAT | 204 | 2024-10-10 | 100.1 | 100.1 | 100.1 | 100.1 | 100.1 | NULL |
| FLAT | 205 | 2024-10-11 | 100.1 | 100.1 | 100.1 | 100.1 | 100.1 | NULL |
| GOLDEN | 200 | 2024-10-04 | 100.0 | 100.0 | NULL | 100.0 | 100.0 | NULL |
| GOLDEN | 201 | 2024-10-07 | 110.0 | 100.0 | 100.0 | 100.2 | 100.05 | golden_cross |
| GOLDEN | 202 | 2024-10-08 | 110.0 | 100.2 | 100.05 | 100.4 | 100.1 | NULL |
| GOLDEN | 203 | 2024-10-09 | 110.0 | 100.4 | 100.1 | 100.6 | 100.15 | NULL |
| SWING | 200 | 2024-10-04 | 100.0 | 100.0 | NULL | 100.0 | 100.0 | NULL |
| SWING | 201 | 2024-10-07 | 110.0 | 100.0 | 100.0 | 100.2 | 100.05 | golden_cross |
| SWING | 202 | 2024-10-08 | 70.0 | 100.2 | 100.05 | 99.6 | 99.9 | death_cross |
| TOUCH | 200 | 2024-10-04 | 100.0 | 100.0 | NULL | 100.0 | 100.0 | NULL |
| TOUCH | 201 | 2024-10-07 | 110.0 | 100.0 | 100.0 | 100.2 | 100.05 | golden_cross |
| TOUCH | 202 | 2024-10-08 | 90.0 | 100.2 | 100.05 | 100.0 | 100.0 | NULL |
| TOUCH | 203 | 2024-10-09 | 110.0 | 100.0 | 100.0 | 100.2 | 100.05 | golden_cross |
| WARMUP | 200 | 2024-10-04 | 110.0 | 100.0 | NULL | 100.2 | 100.05 | NULL |

**PASS:** warm-up, same-side, and equal sessions emit nothing; crossings emit one event each.

Two series start differently:

- **Warm-up:** 199 closes of 100, then 110. On session 200, `sma_50` (100.2) is above `sma_200` (100.05), but there is
  no previous `sma_200`, so there is no signal.
- **Flat:** 205 closes of 100.1. From session 200, when both averages exist, they are always equal, so there is no signal.
