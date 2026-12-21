# Alteryx to Microsoft Fabric migration

I rebuilt a monthly spend report, originally an Alteryx workflow, as a Microsoft Fabric notebook in PySpark that writes Delta tables. The point of the exercise was to get the new version to produce exactly the same numbers as the old one, and to be able to prove it.

The workflow takes spend transactions, a cost center hierarchy and monthly FX rates. It cleans and dedupes the transactions, keeps the posted ones, maps each to its department and division, converts amounts to USD, and summarizes by month, cost center and spend category. It also writes a division roll-up and a list of rejected records with the reason each one was dropped. The old workflow is written up tool by tool in [`legacy/workflow_spec.md`](legacy/workflow_spec.md).

## Why

Alteryx workflows like this one tend to live on someone's desktop, read and write files on shared drives, and change without much of a trail. Moving one to Fabric is mostly straightforward in code. The hard part is convincing the people who use the report that nothing changed. So I spent as much effort on the comparison as on the rebuild.

## How it works

I wrote down the legacy logic first, including the quirks. Alteryx Designer is licensed software, so [`legacy/reference_pipeline.py`](legacy/reference_pipeline.py) is a pandas version of the same steps, and its outputs are the baseline I compare against.

The PySpark version follows the usual lakehouse layers. Bronze loads the raw CSVs as they are and adds the source file and load time. Silver cleans, dedupes, joins the hierarchy and FX rates, and converts to USD. Gold holds the three report tables. The logic is in [`src/pipeline.py`](src/pipeline.py), and the [notebook](notebooks/fabric_monthly_spend_migration.ipynb) calls it, so the tests run the same code the notebook does.

One change from the old workflow: the Unique tool keeps whichever duplicate comes first, which depends on row order. In PySpark I order the rows explicitly before dropping duplicates so reruns are stable. The duplicates in this data are exact copies, so it doesn't change the result here.

```mermaid
flowchart LR
    subgraph S["Source files (CSV)"]
        T["spend_transactions"]
        C["cost_center_hierarchy"]
        F["fx_rates"]
    end

    subgraph L["Legacy path"]
        A["Alteryx workflow<br/>(spec, tool by tool)"]
        P["pandas reference<br/>implementation"]
        LO["outputs/legacy"]
        A -. represented by .-> P --> LO
    end

    subgraph N["Migrated path: Fabric notebook / PySpark"]
        B["bronze<br/>raw Delta tables"]
        SI["silver<br/>cleansed + enriched<br/>+ exceptions"]
        G["gold<br/>report tables"]
        B --> SI --> G
    end

    MO["outputs/fabric<br/>(CSV export)"]
    R{"Reconciliation<br/>and pytest parity tests"}

    S --> P
    S --> B
    G --> MO
    LO --> R
    MO --> R
```

## Running it

You need Python 3.10+ and Java 17 or 21.

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

python data/generate_data.py        # generated inputs (fixed seed)
python legacy/reference_pipeline.py # legacy baseline outputs
python scripts/run_pipeline.py      # PySpark bronze/silver/gold pipeline
python -m src.reconcile             # compare legacy vs migrated
pytest -q                           # parity tests
```

The notebook runs locally with `jupyter notebook notebooks/fabric_monthly_spend_migration.ipynb`.

## Parity checks

[`src/reconcile.py`](src/reconcile.py) compares each legacy output with the matching gold table. It checks that the columns match, the row counts match, no key is missing on either side, every value matches on the shared keys, and the totals by month (and division) match. Money is compared as decimals, so there's no floating point slack.

Latest run, also saved in [`docs/reconciliation_report.md`](docs/reconciliation_report.md):

| Output table | Legacy rows | Migrated rows | Schema | Row count | Keys | Values | Control totals |
|---|---:|---:|---|---|---|---|---|
| monthly_spend_by_cost_center | 2,063 | 2,063 | pass | pass | pass | pass | pass |
| division_monthly_summary | 48 | 48 | pass | pass | pass | pass | pass |
| exceptions | 2,495 | 2,495 | pass | pass | pass | pass | pass |

The input has 11,263 transaction rows, or 11,223 after removing duplicates. Every one of those ends up either in the report or in the exceptions list, and the tests check that balance. Total `amount_usd` is the same on both sides.

The pytest suite runs the same reconciliation. It also changes an amount and drops a row on purpose to make sure the checks actually fail when something drifts.

## Fabric vs local

In Fabric, attach a lakehouse, upload `src/` and the three CSVs from `data/raw/` to its `Files/` folder, import the notebook and run it. The notebook reuses the Fabric Spark session and writes managed Delta tables named `bronze_*`, `silver_*` and `gold_*`.

Locally, tables are written as Delta files under `outputs/lakehouse/`. If Delta can't load, it falls back to Parquet and prints a note. The outputs are the same either way.

## Notes on moving more than one workflow

[`docs/migration_playbook.md`](docs/migration_playbook.md) has my notes on doing this across a set of workflows: inventory and scoring, parity sign-off, parallel runs, cutover, who does what, and risks. [`docs/workflow_inventory_template.csv`](docs/workflow_inventory_template.csv) is the inventory sheet that goes with it.

## Layout

```
data/        generator and the generated input CSVs
legacy/      Alteryx workflow spec and the pandas baseline
notebooks/   Fabric notebook
src/         pipeline, Spark session helper, reconciliation
scripts/     local runner and notebook builder
tests/       pytest parity tests
docs/        migration notes, inventory sheet, reconciliation report
```

## License

[MIT](LICENSE)
