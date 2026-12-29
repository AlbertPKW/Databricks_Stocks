# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Gold: monthly stock summary and crossover signals
# MAGIC Use the same catalog, schema, and prefix as Silver. This notebook rebuilds two managed
# MAGIC Delta tables from all current Silver rows: one row per ticker and month, and one row per crossover.
# MAGIC Quarantine is never read here.

# COMMAND ----------

active_catalog, active_schema = spark.sql("SELECT current_catalog(), current_schema()").first()
for name, default in {
    "catalog": active_catalog,
    "schema": active_schema,
    "prefix": "stock_hw1",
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

from bar_logic import crossovers_sql, monthly_sql

catalog, schema, prefix = (dbutils.widgets.get(k).strip() for k in ("catalog", "schema", "prefix"))
if not all(re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_-]*", x) for x in (catalog, schema, prefix)):
    raise ValueError("Use letters, digits, underscores, or hyphens for catalog, schema, and prefix.")
if catalog.lower() in {"hive_metastore", "spark_catalog"}:
    raise ValueError("Set the catalog widget to the Unity Catalog catalog used in Silver.")

def table(suffix):
    return f"`{catalog}`.`{schema}`.`{prefix}_{suffix}`"

silver, gold, gold_crossovers = table("silver"), table("gold_monthly"), table("gold_crossovers")
if not spark.catalog.tableExists(silver):
    raise ValueError(f"Run Silver first with these settings: {silver}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Aggregate the available sessions
# MAGIC `close_change_pct` compares the first and last available closes in each month. It is
# MAGIC null when only one session is available. Months can be partial, and the change
# MAGIC does not include dividends.

# COMMAND ----------

spark.sql(f"CREATE OR REPLACE TABLE {gold} USING DELTA AS {monthly_sql(silver)}")

summary = spark.table(gold)
covered = summary.agg({"observed_sessions": "sum"}).first()[0] or 0
assert covered == spark.table(silver).count(), "Gold session counts do not reconcile to Silver."
print(f"Gold contains {summary.count()} monthly rows covering {covered} Silver bars.")
display(summary.orderBy("source", "symbol", "bar_month"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Find golden and death crosses
# MAGIC Compare the 50-session and 200-session averages of `close` with the previous session.
# MAGIC The 201st bar is the first that can signal. The table is published even if it is empty.

# COMMAND ----------

spark.sql(f"CREATE OR REPLACE TABLE {gold_crossovers} USING DELTA AS {crossovers_sql(silver)}")

events = spark.table(gold_crossovers)
event_count = events.count()
assert not events.groupBy("source", "symbol", "bar_interval", "bar_date").count().where("count > 1").take(1)
print(f"Gold contains {event_count} crossover events.")
display(events.orderBy("source", "symbol", "bar_date"))

# COMMAND ----------

# Return a summary to the driver notebook.
dbutils.notebook.exit(json.dumps({
    "monthly_rows": summary.count(), "observed_sessions": covered, "crossover_events": event_count,
}))
