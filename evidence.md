# Evidence

## 1. Run settings

> **TO DO:** fill in from the output of `00_run_pipeline`.

| Setting | Value |
| --- | --- |
| catalog | |
| schema | |
| prefix | |
| symbols | |
| start | |
| end (exclusive) | |
| Bronze `batch_id` | |
| inject_bad_bar / run_storage_lab | no / no |

## 2. Pipeline output

> **TO DO:** paste the `Bronze:`, `Silver:`, and `Gold:` lines printed by `00_run_pipeline`. The Silver line
> includes the `zero_volume` warning count. Add a screenshot of the finished run if you want one.

## 3. Live run: published tables and replay

> **TO DO:** paste the Markdown printed by the last cell of `04_evidence`. It covers the Bronze batch, Silver
> counts and samples, quarantine, the monthly reconciliation, crossovers, and the replay comparison.

## 4. Inline Spark checks

Source: `05_inline_checks.py`. All rows are made up and separate from the live tables. The notebook calls the same
`bar_logic.py` functions as Silver and Gold. The results below are from local Spark 4.0.1.

> **TO DO:** run the notebook in Databricks too, and confirm that you see the same results and four PASS lines.

### Silver rules

| symbol | date | weekday | volume | close | outcome | Shows |
| --- | --- | --- | --- | --- | --- | --- |
| AAPL | 2025-02-01 | Sat | 1200.5 | 101.0 | `weekend_session` | Weekend and fractional: one reason only |
| AAPL | 2025-02-02 | Sun | 1200.0 | 101.0 | `weekend_session` | Sunday is caught too |
| AAPL | 2025-02-03 | Mon | 1200.5 | 101.0 | `fractional_volume` | Weekday with fractional volume |
| AAPL | 2025-02-04 | Tue | 0.0 | 101.0 | accepted | Zero volume is kept |
| AAPL | 2025-02-05 | Wed | 1200.0 | 101.0 | accepted | Whole-valued double passes; exact duplicate collapsed |
| MSFT | 2025-02-01 | Sat | -1.0 | 101.0 | `invalid_ohlcv` | Baseline checks run before the weekend check |
| MSFT | 2025-02-03 | Mon | 500.0 and 600.0 | 101.0 | `conflicting_bar_key` (both) | Two valid versions conflict |
| MSFT | 2025-02-04 | Tue | 500.0 | 101.0 | accepted | Its only rival was already rejected |
| MSFT | 2025-02-04 | Tue | 500.5 | 101.0 | `fractional_volume` | Rejected before conflict handling |
| MSFT | 2025-02-05 | Wed | 0.0 | 101.0 and 102.0 | `conflicting_bar_key` (both) | Not counted as warnings |

The `zero_volume` warning count is **1**. With no zero-volume bars, the check still returns a row with count **0**.

### Zero-volume bar in the monthly rollup

| Input | observed_sessions | total_volume |
| --- | --- | --- |
| Zero-volume AAPL bar alone | 1 | 0.0 |
| Both accepted AAPL bars | 2 | 1200.0 |

### Crossovers

Each series has 200 closes of 100, then the closes shown.

| Case | Session | close | prev sma_50 | prev sma_200 | sma_50 | sma_200 | Signal |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Golden cross | 201 | 110 | 100.0 | 100.0 | 100.2 | 100.05 | `golden_cross` |
| Same side afterwards | 202 | 110 | 100.2 | 100.05 | 100.4 | 100.1 | none |
| Death cross | 201 | 90 | 100.0 | 100.0 | 99.8 | 99.95 | `death_cross` |
| Same side afterwards | 202 | 90 | 99.8 | 99.95 | 99.6 | 99.9 | none |
| Strictly above to strictly below | 202 | 70 | 100.2 | 100.05 | 99.6 | 99.9 | `death_cross` |
| Equal on the current session | 202 | 90 | 100.2 | 100.05 | 100.0 | 100.0 | none |

Two series start differently:

- **Warm-up:** 199 closes of 100, then 110. On session 200, `sma_50` (100.2) is above `sma_200` (100.05), but there is
  no previous `sma_200`, so there is no signal.
- **Flat:** 205 closes of 100.1. The averages are always equal, so there is no signal.
