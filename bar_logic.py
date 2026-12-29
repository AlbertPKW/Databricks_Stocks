"""Rules shared by Silver, Gold, the evidence notebook, and the inline checks.

Keeping them here means the inline checks exercise the same code as the live pipeline.
"""

from pyspark.sql import Window, functions as F

PRICES = ("open", "high", "low", "close", "volume")
KEY = ("source", "symbol", "bar_interval", "bar_date")
COLUMNS = (*KEY, *PRICES)
WEEKEND_SYMBOLS = ("AAPL", "MSFT", "NVDA")
BAR_SCHEMA = "array<struct<date:string,open:double,high:double,low:double,close:double,volume:double>>"

_FINITE = " AND ".join(f"abs({name}) <= 1.7976931348623157E308D" for name in PRICES)
# Used for the row check and for Silver's Delta CHECK constraint.
VALID_OHLCV = f"""
  {_FINITE}
  AND open > 0 AND high > 0 AND low > 0 AND close > 0 AND volume >= 0
  AND high >= greatest(open, close, low)
  AND low <= least(open, close, high)
"""


# ---------- Silver ----------

def parse_bars(batch):
    """Turn Bronze rows (one JSON payload per ticker) into one row per bar."""
    return (
        batch.withColumn("record", F.explode_outer(F.from_json("payload", BAR_SCHEMA)))
        .select("source", "symbol", "bar_interval", "requested_from", "requested_to_exclusive",
                F.col("record").isNull().alias("missing_record"),
                F.col("record.date").alias("raw_date"),
                *(F.col(f"record.{name}").alias(name) for name in PRICES))
        .withColumn("bar_date", F.expr("try_cast(raw_date AS DATE)"))
    )


def classify_bars(bars):
    """Add reject_reason. NULL means accepted. The first matching rule wins."""
    yahoo_daily = (F.col("source") == "yahoo") & (F.col("bar_interval") == "1d")
    # dayofweek: 1 = Sunday, 7 = Saturday
    weekend = (yahoo_daily & F.col("symbol").isin(*WEEKEND_SYMBOLS)
               & F.dayofweek("bar_date").isin(1, 7))
    # The remainder after dividing by 1 is the fractional part: 1200.0 -> 0, 1200.5 -> 0.5
    fractional = yahoo_daily & (F.col("volume") % 1 != 0)

    checked = bars.dropDuplicates().withColumn(
        "reject_reason",
        # Baseline row checks from the lab
        F.when(F.col("missing_record"), F.lit("missing_or_unparseable_record"))
         .when(~F.coalesce(F.expr("""
             raw_date = CAST(bar_date AS STRING)
             AND bar_date >= CAST(requested_from AS DATE)
             AND bar_date < CAST(requested_to_exclusive AS DATE)
         """), F.lit(False)), F.lit("invalid_session_date"))
         .when(~F.coalesce(F.expr(VALID_OHLCV), F.lit(False)), F.lit("invalid_ohlcv"))
        # Homework rules, in the required order
         .when(weekend, F.lit("weekend_session"))
         .when(fractional, F.lit("fractional_volume"))
    )
    # Conflicts are counted only among the bars that passed every check above.
    return checked.withColumn(
        "valid_versions",
        F.sum(F.col("reject_reason").isNull().cast("int")).over(Window.partitionBy(*KEY)),
    ).withColumn(
        "reject_reason",
        F.when(F.col("reject_reason").isNull() & (F.col("valid_versions") > 1),
               F.lit("conflicting_bar_key")).otherwise(F.col("reject_reason")),
    )


def accepted_bars(classified):
    return classified.where("reject_reason IS NULL").select(*COLUMNS)


def warning_counts(accepted):
    """Always return one row, including when the zero-volume count is 0."""
    return accepted.agg(
        F.count(F.when((F.col("source") == "yahoo") & (F.col("bar_interval") == "1d")
                       & (F.col("volume") == 0), 1)).alias("warning_count")
    ).select(F.lit("zero_volume").alias("warning"), "warning_count")


# ---------- Gold ----------

def monthly_sql(relation):
    """The lab's monthly rollup, reading from a table or temp view."""
    return f"""
WITH monthly AS (
  SELECT
    source, symbol, bar_interval, trunc(bar_date, 'MONTH') AS bar_month,
    min(bar_date) AS first_session, max(bar_date) AS last_session,
    count(*) AS observed_sessions,
    min_by(open, bar_date) AS first_open,
    max(high) AS period_high,
    min(low) AS period_low,
    min_by(close, bar_date) AS first_close,
    max_by(close, bar_date) AS last_close,
    sum(volume) AS total_volume
  FROM {relation}
  GROUP BY source, symbol, bar_interval, trunc(bar_date, 'MONTH')
)
SELECT *,
  CASE WHEN observed_sessions > 1
    THEN 100.0 * (last_close / first_close - 1.0)
  END AS close_change_pct
FROM monthly
"""


def sma_sql(relation):
    """Every daily bar with its current and previous SMAs, and signal_type (NULL = no event).

    Closes are averaged as decimals. Averaging doubles leaves tiny rounding differences, so
    a flat price could look like a crossover when the two averages are really equal.
    """
    series = "PARTITION BY source, symbol, bar_interval ORDER BY bar_date"
    return f"""
WITH numbered AS (
  SELECT source, symbol, bar_interval, bar_date, close,
    row_number() OVER ({series}) AS session_number,
    avg(CAST(close AS DECIMAL(28, 12))) OVER ({series} ROWS BETWEEN 49 PRECEDING AND CURRENT ROW) AS avg_50,
    avg(CAST(close AS DECIMAL(28, 12))) OVER ({series} ROWS BETWEEN 199 PRECEDING AND CURRENT ROW) AS avg_200
  FROM {relation}
  WHERE bar_interval = '1d'
), full_windows AS (
  SELECT source, symbol, bar_interval, bar_date, close, session_number,
    CASE WHEN session_number >= 50 THEN avg_50 END AS sma_50,
    CASE WHEN session_number >= 200 THEN avg_200 END AS sma_200
  FROM numbered
), compared AS (
  SELECT *,
    lag(sma_50) OVER ({series}) AS prev_sma_50,
    lag(sma_200) OVER ({series}) AS prev_sma_200
  FROM full_windows
)
SELECT source, symbol, bar_interval, bar_date, close, session_number,
  CAST(prev_sma_50 AS DOUBLE) AS prev_sma_50, CAST(prev_sma_200 AS DOUBLE) AS prev_sma_200,
  CAST(sma_50 AS DOUBLE) AS sma_50, CAST(sma_200 AS DOUBLE) AS sma_200,
  CASE
    WHEN prev_sma_50 <= prev_sma_200 AND sma_50 > sma_200 THEN 'golden_cross'
    WHEN prev_sma_50 >= prev_sma_200 AND sma_50 < sma_200 THEN 'death_cross'
  END AS signal_type
FROM compared
"""


def crossovers_sql(relation):
    """One row per crossover event."""
    return f"""
SELECT source, symbol, bar_interval, bar_date, sma_50, sma_200, signal_type
FROM ({sma_sql(relation)})
WHERE signal_type IS NOT NULL
"""
