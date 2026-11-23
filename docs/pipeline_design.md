# Pipeline design — `pl_retail_daily_load`

Built in **Fabric Data Factory** (Workspace → New item → Data pipeline). Notebook activities call the notebooks in
`notebooks/ipynb/`; parameters flow through the *parameters cell* in each notebook.

```mermaid
flowchart LR
    T([Schedule trigger<br/>daily 02:00 IST]) --> A[nb_01_bronze_ingestion]
    A -- success --> B[nb_02_silver_transform]
    B -- success --> C[nb_03_gold_star_schema]
    C -- success --> D[nb_04_data_quality<br/>fail_on_error = true]
    D -- success --> E[Refresh semantic model]
    A -- fail --> X[Notify: Teams / Outlook]
    B -- fail --> X
    C -- fail --> X
    D -- fail --> X
```

## Activities
| # | Activity | Settings |
|---|---|---|
| 1 | **Notebook** `nb_01_bronze_ingestion` | params: `run_date = @pipeline().parameters.run_date`, `full_reload = @pipeline().parameters.full_reload`; retry 2, interval 60 s |
| 2 | **Notebook** `nb_02_silver_transform` | same params; **On success** of #1 |
| 3 | **Notebook** `nb_03_gold_star_schema` | `full_reload` only; **On success** of #2 |
| 4 | **Notebook** `nb_04_data_quality` | `fail_on_error = true`; **On success** of #3 |
| 5 | **Semantic model refresh** (or Power BI refresh activity) | **On success** of #4 — never refresh BI on data that failed the gate |
| 6 | **Teams / Office 365 Outlook** | **On fail** of #1–#4; message includes `@pipeline().RunId` and the failed activity name |

## Pipeline parameters
| Name | Type | Default | Purpose |
|---|---|---|---|
| `run_date` | string | `""` | blank = all new partitions; a date = replay one partition |
| `full_reload` | bool | `false` | ignore watermarks (backfill / disaster recovery) |

## Schedule
Daily at 02:00 IST. For backfills run manually with `full_reload = true`.

## Weekly maintenance pipeline
A second pipeline `pl_retail_maintenance` runs `nb_05_maintenance` every Sunday (OPTIMIZE + VACUUM).

## Operational runbook (good to know for interviews)
* **A DQ check failed** → open `ops.dq_results` (or the DQ report page), find the failing check, query
  `silver.quarantine_<entity>` and filter `_dq_failed_rules` to see rows and reasons; fix at source, drop the file back
  in landing and rerun with `run_date`.
* **Duplicate suspicion** → `gold_fact_unique_grain` and the Silver unique-key checks guard this; re-runs are idempotent.
* **Late-arriving data** → items/orders arriving after the first load re-trigger only the affected `order_id`s in Gold.
