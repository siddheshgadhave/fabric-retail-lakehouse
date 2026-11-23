# Setup guide — run the project in Microsoft Fabric

> The notebooks target Fabric's Spark runtime (PySpark + Delta). They were developed against the documented Fabric APIs,
> but **run them end-to-end in your own workspace before presenting the project** and fix any runtime-specific
> differences you hit (see *Troubleshooting*). A Fabric free trial or any paid capacity works.

## 0. Prerequisites
* A Fabric-enabled workspace on a trial or paid capacity.
* This repo cloned locally, Python 3.10+ for the data generator (`pip install -r requirements.txt`).

## 1. Create the Lakehouse
1. Workspace → **New item → Lakehouse**, name it `lh_retail`.
2. Tick **Lakehouse schemas** when creating it (needed for `bronze.`, `silver.`, `gold.`, `ops.` namespaces).
   If your tenant doesn't offer schemas, search-and-replace `bronze.` → `bronze_` etc. in the notebooks.

## 2. Generate and upload sample data
```bash
python data_generator/generate_data.py --out sample_output --days 30 --orders-per-day 800
```
Upload `sample_output/landing` to **`Files/landing`** in the lakehouse (OneLake file explorer, or *Upload folder* in the portal).
Also upload `config/dq_rules.json` to **`Files/config/dq_rules.json`**.

## 3. Import the notebooks
Workspace → **Import → Notebook** → select all files in `notebooks/ipynb/`.
Open each notebook and **attach `lh_retail` as the default lakehouse**.

## 4. First run (manual, in order)
| Step | Notebook | Expected result |
|---|---|---|
| 1 | `nb_01_bronze_ingestion` | `bronze.*` tables; 5 entities loaded |
| 2 | `nb_02_silver_transform` | `silver.*` + `silver.quarantine_*` with a few % of rows |
| 3 | `nb_03_gold_star_schema` | `gold.dim_*`, `gold.fact_sales`, aggregates |
| 4 | `nb_04_data_quality` | all `error` checks pass; report table displayed |

Idempotency test (worth demoing): run step 1 again → "nothing to load". Run it with `run_date = 2026-01-05` →
only that partition is replaced; row counts don't change.

## 5. Incremental test
Generate more days and upload only the new partitions:
```bash
python data_generator/generate_data.py --out sample_output2 --start-date 2026-01-31 --days 7 --seed 43
```
Re-run notebooks 01 → 04. Verify `ops.watermarks` advanced and `gold.fact_sales` grew without duplicates.

## 6. Orchestrate with a pipeline
Follow [`pipeline_design.md`](pipeline_design.md).

## 7. SQL endpoint & semantic model
1. Open the lakehouse **SQL analytics endpoint** → run `sql/01_gold_views.sql`, then try `sql/02_analytics_queries.sql`.
2. Lakehouse → **New semantic model** → pick the `gold.*` tables → it uses **Direct Lake**.
3. Create the relationships listed at the top of `semantic_model/measures.dax`, mark `dim_date[date]` as the date table, add the measures.
4. Build the report: KPI cards (Net Sales, Orders, AOV, Margin %), monthly trend with YoY, category share, store map/region bars, RFM segment donut, and a **Data quality** page from `ops.dq_results`.

## 8. Source control & CI/CD (talking point)
Workspace settings → **Git integration** → connect this GitHub repo (branch `main`). Use feature branches +
pull requests; use **deployment pipelines** (Dev → Test → Prod) to promote. The GitHub Action in this repo
runs the static tests on every push.

## Troubleshooting
| Symptom | Likely cause / fix |
|---|---|
| `Table or view not found: bronze.orders` | Default lakehouse not attached, or the lakehouse has no schemas enabled |
| `notebookutils` not found | Use `mssparkutils.fs.ls` on older runtimes |
| `spark.sql.parquet.vorder.default` has no effect | Config name differs by runtime — check *V-Order* docs for your runtime version |
| `OPTIMIZE … VORDER` syntax error | Falls back to plain `OPTIMIZE` automatically in `nb_05` |
| DQ gate fails on `gold_net_sales_reconciles_to_silver` | A decimal rounding difference > 1.0; inspect with the query inside `dq_rules.json` |
