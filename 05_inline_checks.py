# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Inline checks: cases the live data may not contain
# MAGIC These rows are made up. They go through the same `bar_logic.py` functions as Silver and Gold
# MAGIC and stay in temporary views, so no live table is read or written.

# COMMAND ----------

import os
import sys

# Serverless doesn't guarantee the working directory, so add this notebook's folder to the import path.
try:
    context = dbutils.notebook.entry_point.getDbutils().notebook().getContext()
    folder = os.path.dirname(context.notebookPath().get())
    sys.path.append(folder if folder.startswith("/Workspace") else "/Workspace" + folder)
except Exception as exc:
    print(f"Using the default import path ({type(exc).__name__}).")

# COMMAND ----------

import json
from datetime import date, timedelta

from bar_logic import (accepted_bars, classify_bars, crossovers_sql, monthly_sql, parse_bars,
                       sma_sql, warning_counts)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Silver rules
# MAGIC 2025-02-01 is a Saturday and 2025-02-02 is a Sunday. The rest are weekdays.

# COMMAND ----------

def bar(day, volume, close=101.0):
    return {"date": day, "open": 100.0, "high": 105.0, "low": 95.0, "close": close, "volume": volume}


payloads = {
    "AAPL": [
        bar("2025-02-01", 1200.5),               # weekend AND fractional: only weekend_session
        bar("2025-02-02", 1200.0),               # weekend
        bar("2025-02-03", 1200.5),               # weekday, fractional
        bar("2025-02-04", 0.0),                  # zero volume: accepted with a warning
        bar("2025-02-05", 1200.0),               # normal
        bar("2025-02-05", 1200.0),               # exact duplicate: collapsed
    ],
    "MSFT": [
        bar("2025-02-01", -1.0),                 # weekend, but the baseline check comes first
        bar("2025-02-03", 500.0), bar("2025-02-03", 600.0),  # two valid versions: conflict
        bar("2025-02-04", 500.0), bar("2025-02-04", 500.5),  # fractional one goes first, no conflict
        bar("2025-02-05", 0.0), bar("2025-02-05", 0.0, 102.0),  # conflicting zeros: no warning
    ],
}
batch = spark.createDataFrame(
    [("yahoo", symbol, "1d", "2025-02-01", "2025-02-08", json.dumps(bars))
     for symbol, bars in payloads.items()],
    "source string, symbol string, bar_interval string, requested_from string, "
    "requested_to_exclusive string, payload string")

classified = classify_bars(parse_bars(batch))
results = classified.selectExpr("symbol", "raw_date", "date_format(bar_date, 'E') AS weekday", "volume",
                                "close", "coalesce(reject_reason, 'ACCEPTED') AS outcome"
                                ).orderBy("symbol", "raw_date", "volume", "close")
results.show(50, truncate=False)

actual = [(r.symbol, r.raw_date, r.volume, r.outcome) for r in results.collect()]
assert actual == [
    ("AAPL", "2025-02-01", 1200.5, "weekend_session"),
    ("AAPL", "2025-02-02", 1200.0, "weekend_session"),
    ("AAPL", "2025-02-03", 1200.5, "fractional_volume"),
    ("AAPL", "2025-02-04", 0.0, "ACCEPTED"),
    ("AAPL", "2025-02-05", 1200.0, "ACCEPTED"),
    ("MSFT", "2025-02-01", -1.0, "invalid_ohlcv"),
    ("MSFT", "2025-02-03", 500.0, "conflicting_bar_key"),
    ("MSFT", "2025-02-03", 600.0, "conflicting_bar_key"),
    ("MSFT", "2025-02-04", 500.0, "ACCEPTED"),
    ("MSFT", "2025-02-04", 500.5, "fractional_volume"),
    ("MSFT", "2025-02-05", 0.0, "conflicting_bar_key"),
    ("MSFT", "2025-02-05", 0.0, "conflicting_bar_key"),
], actual
print("PASS: each rejected row has the expected single reason.")

# COMMAND ----------

accepted = accepted_bars(classified)
warnings = warning_counts(accepted)
warnings.show()
assert warnings.first().warning_count == 1
assert warning_counts(accepted.where("volume > 0")).first().warning_count == 0
print("PASS: one zero_volume warning, and a count of 0 is still reported when there are none.")

# The zero-volume bar alone, then together with the other accepted AAPL bar.
accepted.where("symbol = 'AAPL' AND volume = 0").createOrReplaceTempView("inline_zero_volume")
accepted.where("symbol = 'AAPL'").createOrReplaceTempView("inline_aapl")
alone = spark.sql(monthly_sql("inline_zero_volume")).select("symbol", "bar_month", "observed_sessions", "total_volume")
both = spark.sql(monthly_sql("inline_aapl")).select("symbol", "bar_month", "observed_sessions", "total_volume")
alone.show()
both.show()
assert (alone.first().observed_sessions, alone.first().total_volume) == (1, 0.0)
assert (both.first().observed_sessions, both.first().total_volume) == (2, 1200.0)
print("PASS: the zero-volume bar adds one session and zero volume.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Crossover rules
# MAGIC Each series starts with 200 closes of 100 (or a flat 100.1), then moves.

# COMMAND ----------

closes = {
    "GOLDEN": [100.0] * 200 + [110.0] * 3,       # crosses above on session 201, then stays above
    "DEATH": [100.0] * 200 + [90.0] * 3,         # crosses below on session 201, then stays below
    "SWING": [100.0] * 200 + [110.0, 70.0],      # strictly above, then strictly below
    "TOUCH": [100.0] * 200 + [110.0, 90.0, 110.0],  # above, exactly equal, above again
    "FLAT": [100.1] * 205,                       # always equal: never signals
    "WARMUP": [100.0] * 199 + [110.0],           # 200 bars: no previous sma_200, so no signal
}
rows = []
for symbol, series in closes.items():
    day = date(2024, 1, 1)
    for close in series:
        while day.weekday() >= 5:
            day += timedelta(days=1)
        rows.append(("yahoo", symbol, "1d", day, close))
        day += timedelta(days=1)
spark.createDataFrame(rows, "source string, symbol string, bar_interval string, bar_date date, close double"
                      ).createOrReplaceTempView("inline_closes")

steps = spark.sql(sma_sql("inline_closes")).where("session_number >= 200").select(
    "symbol", "session_number", "bar_date", "close", "prev_sma_50", "prev_sma_200",
    "sma_50", "sma_200", "signal_type").orderBy("symbol", "session_number")
steps.show(50, truncate=False)

signals = [(r.symbol, r.session_number, r.signal_type) for r in
           spark.sql(sma_sql("inline_closes")).where("signal_type IS NOT NULL")
           .orderBy("symbol", "session_number").collect()]
assert signals == [
    ("DEATH", 201, "death_cross"),
    ("GOLDEN", 201, "golden_cross"),
    ("SWING", 201, "golden_cross"), ("SWING", 202, "death_cross"),
    ("TOUCH", 201, "golden_cross"), ("TOUCH", 203, "golden_cross"),
], signals
assert spark.sql(crossovers_sql("inline_closes")).count() == len(signals)
print("PASS: warm-up, same-side, and equal sessions emit nothing; crossings emit one event each.")
