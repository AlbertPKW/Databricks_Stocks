# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Run the pipeline: Bronze, then Silver, then Gold
# MAGIC This is the single entry point. Set the widgets and choose **Run all**.
# MAGIC Bronze returns its `batch_id`, and this notebook passes it to Silver.
# MAGIC `dbutils.notebook.run` raises an error if a stage fails, so later stages don't start.

# COMMAND ----------

active_catalog, active_schema = spark.sql("SELECT current_catalog(), current_schema()").first()
for name, default in {
    "catalog": active_catalog,
    "schema": active_schema,
    "prefix": "stock_hw1",
    "symbols": "AAPL,MSFT,NVDA",
    "start": "2024-01-02",
    "end": "2026-01-01",
}.items():
    dbutils.widgets.text(name, default)

# COMMAND ----------

import json

TIMEOUT_SECONDS = 1800
params = {name: dbutils.widgets.get(name).strip()
          for name in ("catalog", "schema", "prefix", "symbols", "start", "end")}
target = {name: params[name] for name in ("catalog", "schema", "prefix")}
print("Run settings:", json.dumps(params, indent=2))

# COMMAND ----------

# 1. Bronze: fetch from Yahoo and save the raw snapshots.
bronze_result = json.loads(dbutils.notebook.run("./01_bronze", TIMEOUT_SECONDS, params))
batch_id = bronze_result["batch_id"]
print("Bronze:", bronze_result)

# COMMAND ----------

# 2. Silver: validate exactly the batch that Bronze returned.
silver_result = json.loads(dbutils.notebook.run("./02_silver", TIMEOUT_SECONDS, {
    **target, "batch_id": batch_id, "inject_bad_bar": "no", "run_storage_lab": "no",
}))
if silver_result["batch_id"] != batch_id:
    raise RuntimeError("Silver processed a different batch from the one Bronze returned.")
print("Silver:", silver_result)

# COMMAND ----------

# 3. Gold: rebuild the monthly summary and the crossover events.
gold_result = json.loads(dbutils.notebook.run("./03_gold", TIMEOUT_SECONDS, target))
print("Gold:", gold_result)

# COMMAND ----------

print("Pipeline finished. Use these settings in 04_evidence:")
print(json.dumps({**target, "batch_id": batch_id}, indent=2))
