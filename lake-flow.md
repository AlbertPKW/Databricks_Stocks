# Lake flow

```mermaid
flowchart TD
  Y["Yahoo Finance<br/>daily bars: AAPL, MSFT, NVDA"] --> B[("prefix_bronze<br/>raw JSON snapshot per ticker")]
  B -->|"batch_id returned to 00_run_pipeline,<br/>then passed to Silver"| P["Parse payload,<br/>collapse exact duplicates"]

  subgraph SILVER["Silver checks for this batch_id, in order"]
    P --> C0{"Baseline checks:<br/>record, date, OHLCV"}
    C0 -->|pass| C1{"1. Weekend bar?"}
    C1 -->|no| C2{"2. Fractional volume?"}
    C2 -->|no| CK{"Conflicting versions<br/>of the same bar key?"}
    CK -->|no| C3{"3. Zero volume?"}
  end

  C0 -->|"missing_or_unparseable_record,<br/>invalid_session_date, invalid_ohlcv"| Q[("prefix_quarantine<br/>bar + reject_reason + batch_id")]
  C1 -->|weekend_session| Q
  C2 -->|fractional_volume| Q
  CK -->|conflicting_bar_key| Q

  C3 -->|"no"| S[("prefix_silver<br/>one row per bar key")]
  C3 -->|"yes: still accepted"| S
  C3 -.->|"count, even if 0"| W["zero_volume warning count<br/>Silver output and driver output"]

  S --> M["Monthly rollup"] --> GM[("prefix_gold_monthly")]
  S --> A["Daily SMA 50 and SMA 200,<br/>compared with previous session"] --> GC[("prefix_gold_crossovers<br/>golden_cross / death_cross")]

  X1["Inline example: AAPL Sat 2025-02-01<br/>volume 1200.5"] -.-> C1
  X2["Inline example: AAPL Tue 2025-02-04<br/>volume 0"] -.-> C3

  classDef reject fill:#fde2e1,stroke:#b3261e,color:#410e0b
  classDef warn fill:#fff3cd,stroke:#a67c00,color:#3d2e00
  classDef table fill:#dbeafe,stroke:#1d4ed8,color:#0b1f4d
  classDef example fill:#ffffff,stroke:#666666,color:#222222,stroke-dasharray:4 3
  class Q reject
  class W warn
  class B,S,GM,GC table
  class X1,X2 example
```

`prefix` is the pipeline's `prefix` setting. Nothing flows out of quarantine into Gold.

## Two bars traced through

Both are **inline examples** from `05_inline_checks.py`, not live Yahoo data.

| Bar | Path | Result |
| --- | --- | --- |
| AAPL, Saturday 2025-02-01, volume 1200.5 | Passes the baseline checks, then stops at check 1. The fractional-volume check never applies. | Rejected with the single reason `weekend_session`. In a live run, it would go to `prefix_quarantine` with its `batch_id` and never reach Gold. |
| AAPL, Tuesday 2025-02-04, volume 0 | Passes every check and is counted as a `zero_volume` warning. | Accepted. It adds 1 session and 0 volume to the monthly rollup. In a live run, its close would also count towards the SMAs. |
