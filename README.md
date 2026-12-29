# Spark Homework 1: setup and launch

## Files

| File | Type in Databricks | Purpose |
| --- | --- | --- |
| `00_run_pipeline.py` | Notebook | **Entry point.** Runs Bronze, Silver, and Gold in order and passes `batch_id` |
| `01_bronze.py`, `02_silver.py`, `03_gold.py` | Notebooks | The three stages |
| `04_evidence.py` | Notebook | Checks the published tables, replays the batch, prints Markdown for `evidence.md` |
| `05_inline_checks.py` | Notebook | Tests rules and signals on made-up rows, without touching live tables |
| `bar_logic.py` | Python file | Validation, warning, rollup, and crossover rules |
| `fetch_yahoo.py` | Python file | Yahoo downloader from the lab, unchanged |
| `evidence.md`, `lake-flow.md` | Markdown | Results and diagram |

## Setup

1. Push these files to a Git repo and open it as a Databricks Git folder. Keep them all in one folder.
   If you upload them instead, import the numbered files as notebooks and the other two `.py` files as plain files.
2. Select **Serverless** compute. Bronze installs `yfinance==1.9.0` itself. The workspace needs outbound access to Yahoo.
3. Use a Unity Catalog schema where you can create tables, and a prefix that has never been used.

## Launch

1. Open `00_run_pipeline`, run the first code cell to show the widgets, and set `catalog`, `schema`, and `prefix`.
   The default dates, 2024-01-02 to 2026-01-01 (exclusive), cover about 500 sessions per ticker.
2. Choose **Run all**. If a stage fails, the later stages don't start.
3. Copy the printed `batch_id`. Open `04_evidence`, set the same `catalog`, `schema`, `prefix`, and `batch_id`, and choose **Run all**.
4. Run `05_inline_checks`. It has no settings.

If you edit `bar_logic.py`, start a new notebook session so the old version isn't reused.
