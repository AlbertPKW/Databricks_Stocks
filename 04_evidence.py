# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Evidence: check the published tables, replay the batch, compare
# MAGIC Run this after `00_run_pipeline`, with the same `catalog`, `schema`, and `prefix` and the printed
# MAGIC `batch_id`. It replays Silver and Gold but never runs Bronze, so nothing is fetched from Yahoo.
# MAGIC The last cell prints Markdown to paste into `evidence.md`.

# COMMAND ----------

active_catalog, active_schema = spark.sql("SELECT current_catalog(), current_schema()").first()
for name, default in {
    "catalog": active_catalog,
    "schema": active_schema,
    "prefix": "stock_hw1",
    "batch_id": "",
}.items():
    dbutils.widgets.text(name, default)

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
import re

from pyspark.sql import functions as F

from bar_logic import COLUMNS, KEY, accepted_bars, classify_bars, parse_bars, sma_sql

target = {name: dbutils.widgets.get(name).strip() for name in ("catalog", "schema", "prefix")}
if not all(re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_-]*", value) for value in target.values()):
    raise ValueError("Use letters, digits, underscores, or hyphens for catalog, schema, and prefix.")
batch_id = dbutils.widgets.get("batch_id").strip()
if not batch_id:
    raise ValueError("Set batch_id to the value printed by 00_run_pipeline.")


def table(suffix):
    return f"`{target['catalog']}`.`{target['schema']}`.`{target['prefix']}_{suffix}`"


bronze, silver, quarantine = table("bronze"), table("silver"), table("quarantine")
monthly, crossovers = table("gold_monthly"), table("gold_crossovers")
report = []


def show(title, df):
    """Display a result and keep a Markdown copy for evidence.md."""
    rows = df.collect()
    lines = [f"### {title}", ""]
    if rows:
        lines += ["| " + " | ".join(df.columns) + " |", "|" + " --- |" * len(df.columns)]
        lines += ["| " + " | ".join(str(value) for value in row) + " |" for row in rows]
    else:
        lines.append("No rows.")
    report.append("\n".join(lines))
    print(title)
    display(df)
    return rows

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Bronze to Silver

# COMMAND ----------

batch = spark.table(bronze).where(F.col("batch_id") == batch_id)
snapshots = show("Bronze snapshots for this batch", batch.select(
    "batch_id", "symbol", "requested_from", "requested_to_exclusive", "fetched_at",
    F.expr("json_array_length(payload)").alias("bars_in_payload"),
).orderBy("symbol"))
assert snapshots, "Batch not found in Bronze."

# Re-derive the accepted bars from this Bronze batch. Each one must be in Silver, value for value.
expected = accepted_bars(classify_bars(parse_bars(batch)))
missing = expected.exceptAll(spark.table(silver).select(*COLUMNS)).count()
assert missing == 0, f"{missing} accepted bars from this batch are not in Silver."
report.append(f"Accepted bars from batch `{batch_id}` missing from Silver: **{missing}** "
              f"(checked {expected.count()} bars, all columns).")

per_ticker = show("Accepted daily bars per ticker in Silver", spark.table(silver).groupBy("symbol").agg(
    F.count("*").alias("accepted_bars"), F.min("bar_date").alias("first_date"),
    F.max("bar_date").alias("last_date")).orderBy("symbol"))
too_short = [row.symbol for row in per_ticker if row.accepted_bars < 201]
assert not too_short, f"Need at least 201 accepted bars per ticker. Use an earlier start for: {too_short}"

show("Sample Silver rows", spark.sql(f"""
  SELECT symbol, bar_date, close, volume FROM (
    SELECT *, row_number() OVER (PARTITION BY symbol ORDER BY bar_date DESC) AS n FROM {silver}
  ) WHERE n <= 3 ORDER BY symbol, bar_date
"""))
show("Quarantine counts by reason for this batch", spark.table(quarantine)
     .where(F.col("batch_id") == batch_id).groupBy("reject_reason").count().orderBy("reject_reason"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Silver to monthly Gold
# MAGIC Reconcile one full month for the first ticker.

# COMMAND ----------

pick = spark.table(monthly).orderBy(F.desc("observed_sessions"), "symbol", "bar_month").first()
reconciled = show(f"Gold and Silver for {pick.symbol}, {pick.bar_month:%Y-%m}", spark.sql(f"""
  SELECT g.symbol, g.bar_month, g.observed_sessions AS gold_sessions, s.sessions AS silver_sessions,
         CAST(g.total_volume AS DECIMAL(38, 0)) AS gold_volume,
         CAST(s.volume AS DECIMAL(38, 0)) AS silver_volume
  FROM {monthly} g JOIN (
    SELECT source, symbol, bar_interval, trunc(bar_date, 'MONTH') AS bar_month,
           count(*) AS sessions, sum(volume) AS volume
    FROM {silver} GROUP BY source, symbol, bar_interval, trunc(bar_date, 'MONTH')
  ) s USING (source, symbol, bar_interval, bar_month)
  WHERE g.symbol = '{pick.symbol}' AND g.bar_month = DATE '{pick.bar_month}'
"""))
assert reconciled[0].gold_sessions == reconciled[0].silver_sessions
assert reconciled[0].gold_volume == reconciled[0].silver_volume

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Crossovers

# COMMAND ----------

show("Published crossover events", spark.table(crossovers).orderBy("symbol", "bar_date"))
sma = spark.sql(sma_sql(silver))
show("First live example of each signal, with previous and current SMAs", sma.where("signal_type IS NOT NULL")
     .withColumn("n", F.expr("row_number() OVER (PARTITION BY signal_type ORDER BY bar_date, symbol)"))
     .where("n = 1").select("signal_type", "symbol", "bar_date", "session_number", "prev_sma_50",
                            "prev_sma_200", "sma_50", "sma_200").orderBy("signal_type"))
sides = show("Which sessions emitted events", sma.withColumn("situation", F.expr("""
    CASE WHEN session_number <= 200 THEN 'warm-up (sessions 1-200)'
         WHEN (prev_sma_50 > prev_sma_200 AND sma_50 > sma_200)
           OR (prev_sma_50 < prev_sma_200 AND sma_50 < sma_200) THEN 'strictly on the same side'
         ELSE 'crossed or touched' END""")).groupBy("situation").agg(
    F.count("*").alias("sessions"), F.count("signal_type").alias("events")).orderBy("situation"))
assert all(row.events == 0 for row in sides if row.situation != "crossed or touched")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Replay Silver and Gold with the saved batch

# COMMAND ----------

def snapshot():
    """Pull the results into Python now, so the replay can't change the 'before' copy."""
    rejects = spark.table(quarantine).where(F.col("batch_id") == batch_id)
    return {
        "Bronze snapshots and fetch times": batch.select("symbol", "fetched_at").orderBy("symbol").collect(),
        "Silver rows": spark.table(silver).select(*COLUMNS).orderBy(*KEY).collect(),
        "Batch quarantine rows by reason": rejects.groupBy("reject_reason").count().orderBy("reject_reason").collect(),
        "Monthly Gold rows": spark.table(monthly).orderBy("source", "symbol", "bar_interval", "bar_month").collect(),
        "Crossover rows": spark.table(crossovers).orderBy(*KEY).collect(),
    }


def size(name, rows):
    return sum(row["count"] for row in rows) if name.startswith("Batch quarantine") else len(rows)


before = snapshot()
silver_result = json.loads(dbutils.notebook.run("./02_silver", 1800, {
    **target, "batch_id": batch_id, "inject_bad_bar": "no", "run_storage_lab": "no",
}))
gold_result = json.loads(dbutils.notebook.run("./03_gold", 1800, target))
after = snapshot()

lines = ["### Before and after replay", "", "| Check | Rows before | Rows after | Contents identical |",
         "| --- | --- | --- | --- |"]
lines += [f"| {name} | {size(name, before[name])} | {size(name, after[name])} | {before[name] == after[name]} |"
          for name in before]
duplicates = spark.table(silver).groupBy(*KEY).count().where("count > 1").count()
lines += ["", f"Duplicate bar keys in Silver after replay: **{duplicates}**", "",
          f"Silver returned `{json.dumps(silver_result)}`", "", f"Gold returned `{json.dumps(gold_result)}`"]
report.append("\n".join(lines))
print("\n".join(lines))
assert before == after, "Replay changed the published results."
assert duplicates == 0
assert silver_result["batch_id"] == batch_id

# COMMAND ----------

# Copy everything below into the "Live run" section of evidence.md.
print("\n\n".join(report))
