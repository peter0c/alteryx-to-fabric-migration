"""Build notebooks/fabric_monthly_spend_migration.ipynb from the cells below.

I keep the notebook source here so diffs are readable. If you edit the notebook,
update this script too, or the sync check will fail.
"""
from __future__ import annotations

from pathlib import Path

import nbformat as nbf

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "notebooks" / "fabric_monthly_spend_migration.ipynb"

MD = "markdown"
CODE = "code"

CELLS = [
(MD, """# Monthly spend report: Alteryx workflow moved to a Fabric notebook

This notebook rebuilds the legacy Alteryx workflow from
[`legacy/workflow_spec.md`](../legacy/workflow_spec.md) in PySpark, split into
bronze, silver and gold layers:

| Layer | What it holds | Alteryx equivalent |
|---|---|---|
| bronze | Raw CSV extracts, loaded as text, plus load metadata | Input Data |
| silver | Cleansed, deduplicated, enriched transactions and an exceptions table | Data Cleansing, Unique, Filter, Join, Formula, Union |
| gold | Report tables that replace the Alteryx outputs | Summarize, Output Data |

The transformations are in [`src/pipeline.py`](../src/pipeline.py). I kept them out
of the notebook so the tests can import the same code.

The inputs come from `data/generate_data.py`, which uses a fixed seed.

To run it in Fabric, attach a lakehouse and upload `src/` and the three CSVs from
`data/raw/` to its `Files/` folder (for example `Files/src/` and `Files/raw/`).
Then run all cells. The tables are saved as managed Delta tables named
`bronze_*`, `silver_*` and `gold_*`.

Locally, install `requirements.txt` and run all cells. Tables go to
`outputs/lakehouse/` as Delta files, or Parquet if Delta can't be loaded.
"""),
(CODE, """import sys
import time
from pathlib import Path

RUN_STARTED = time.perf_counter()

# Fabric mounts the default lakehouse at /lakehouse/default.
FABRIC_LAKEHOUSE = Path("/lakehouse/default/Files")

if FABRIC_LAKEHOUSE.exists():
    ENVIRONMENT = "fabric"
    sys.path.insert(0, str(FABRIC_LAKEHOUSE))  # expects Files/src/
    RAW_DIR = FABRIC_LAKEHOUSE / "raw"
    LAKEHOUSE_DIR = None  # managed tables via saveAsTable
else:
    ENVIRONMENT = "local"
    ROOT = Path.cwd().parent if Path.cwd().name == "notebooks" else Path.cwd()
    sys.path.insert(0, str(ROOT))
    RAW_DIR = ROOT / "data" / "raw"
    LAKEHOUSE_DIR = ROOT / "outputs" / "lakehouse"
    EXPORT_DIR = ROOT / "outputs" / "fabric"

print(f"environment: {ENVIRONMENT}")
print(f"raw data:    {RAW_DIR}")"""),
(CODE, """from src.spark_session import get_spark

# Fabric: returns the notebook's existing session; lakehouse tables are Delta.
# Local: creates a small local session and enables Delta Lake if available.
spark, STORAGE_FORMAT = get_spark()
print(f"storage format: {STORAGE_FORMAT}")"""),
(MD, """## 1. Bronze: land the raw extracts

The legacy workflow reads three CSV files with the Input Data tool. Bronze keeps
them as received, with every column as text, and adds `_source_file` and
`_loaded_at` so a number can be traced back to the file it came from."""),
(CODE, """from src.pipeline import LakehouseWriter, build_bronze, build_gold, build_silver

lake = LakehouseWriter(
    spark,
    root=LAKEHOUSE_DIR or Path("."),
    storage_format=STORAGE_FORMAT,
    use_catalog=(ENVIRONMENT == "fabric"),
)
# Fabric write: df.write.format("delta").mode("overwrite").saveAsTable("bronze_spend_transactions")
bronze = build_bronze(spark, RAW_DIR, lake)
for name, df in bronze.items():
    print(f"bronze_{name}: {df.count()} rows")
bronze["spend_transactions"].show(5, truncate=False)"""),
(MD, """## 2. Silver: cleanse, deduplicate, enrich, and route exceptions

| Step | Alteryx tool | PySpark |
|---|---|---|
| Trim text, standardise currency/status/category | Data Cleansing, Formula | `trim`, `upper`, `initcap` |
| Remove duplicate transaction IDs | Unique | `row_number()` window with a deterministic order |
| Keep posted transactions with an amount | Filter (True / False outputs) | `filter`, with the rejected rows kept for exceptions |
| Attach division, department, region | Join (J / L outputs) | left `join` on `cost_center_id` |
| Drop retired cost centers | Filter | `filter(active_flag == "Y")` |
| Attach the monthly FX rate | Join | left `join` on `posting_month`, `currency` |
| Convert to USD, round to cents | Formula | `round(amount * usd_rate, 2)` with decimals |
| Collect rejected records with a reason | Union | `unionByName` |

One thing I changed here: rejected records don't just disappear. Each one goes to
`silver_spend_exceptions` with a reason code, which makes the row balance check
easier and gives the owners something to fix."""),
(CODE, """silver = build_silver(bronze, lake)
print(f"rows after dedupe: {silver['deduped_count']}")
print(f"silver_spend_transactions: {silver['transactions'].count()} rows")
print(f"silver_spend_exceptions:   {silver['exceptions'].count()} rows")
silver["exceptions"].groupBy("exception_reason").count().orderBy("exception_reason").show()"""),
(MD, """## 3. Gold: report tables

The Summarize tools become `groupBy(...).agg(...)`. Gold holds the three outputs
the legacy workflow produced: the monthly spend report by cost center, the
division roll-up, and the exceptions list."""),
(CODE, """gold = build_gold(silver, lake)
for key in ["report", "summary", "exceptions"]:
    print(f"gold {key}: {gold[key].count()} rows")
gold["summary"].orderBy("posting_month", "division").show(12, truncate=False)"""),
(MD, """## 4. Reconciliation against the legacy output

Locally, the notebook exports the gold tables to CSV and compares them with the
legacy outputs in `outputs/legacy/`. Run `python legacy/reference_pipeline.py`
first so those exist. In Fabric, pull the gold tables out through the SQL
analytics endpoint and run the same checks from
[`src/reconcile.py`](../src/reconcile.py) against the legacy files."""),
(CODE, """if ENVIRONMENT == "local":
    from src.pipeline import export_gold_csv
    from src.reconcile import reconcile, to_markdown

    export_gold_csv(gold, EXPORT_DIR)
    legacy_dir = ROOT / "outputs" / "legacy"
    if legacy_dir.exists():
        results = reconcile(legacy_dir, EXPORT_DIR)
        report = to_markdown(results)
        (ROOT / "outputs" / "reconciliation_report.md").write_text(report)
        print(report)
    else:
        print("Legacy outputs not found; run legacy/reference_pipeline.py to reconcile.")
else:
    print("In Fabric, reconcile gold tables against the legacy outputs with src/reconcile.py.")

print(f"elapsed seconds: {time.perf_counter() - RUN_STARTED:.1f}")"""),
]


def build() -> nbf.NotebookNode:
    nb = nbf.v4.new_notebook()
    nb.metadata.update({
        "kernelspec": {"display_name": "Python 3", "language": "python", "name": "python3"},
        "language_info": {"name": "python"},
    })
    for i, (kind, source) in enumerate(CELLS):
        cell = nbf.v4.new_markdown_cell(source) if kind == MD else nbf.v4.new_code_cell(source)
        cell["id"] = f"cell-{i:02d}"
        nb.cells.append(cell)
    return nb


if __name__ == "__main__":
    nbf.write(build(), OUT)
    print(f"wrote {OUT.relative_to(ROOT)}")
