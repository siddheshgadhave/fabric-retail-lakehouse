# Fabric Retail Lakehouse — Medallion Architecture with Data-Quality Gate

![Platform](https://img.shields.io/badge/Microsoft%20Fabric-Lakehouse%20%7C%20Data%20Factory%20%7C%20Direct%20Lake-0078D4)
![Stack](https://img.shields.io/badge/PySpark-Delta%20Lake-orange)

An end-to-end retail analytics platform on **Microsoft Fabric**: incremental ingestion, a Bronze → Silver → Gold
medallion Lakehouse, a **config-driven data-quality framework with quarantine**, **SCD Type 2** customer history,
a star schema, SQL analytics, and a **Direct Lake** semantic model with DAX measures. Everything runs from synthetic data
produced by a reproducible generator that deliberately injects realistic defects.

## Architecture

```mermaid
flowchart LR
    G[Data generator<br/>CSV per day] --> L[Files/landing]
    L --> B[Bronze<br/>raw + lineage]
    B --> S[Silver<br/>typed · validated · SCD2]
    S --> Q[(Quarantine)]
    S --> Gd[Gold<br/>star schema + aggregates]
    Gd --> SM[Direct Lake<br/>semantic model] --> PBI[Power BI]
    Gd --> SQL[SQL endpoint]
    S -. metrics .-> O[(ops: watermarks,<br/>run log, DQ results)]
    P[Data Factory pipeline] -. orchestrates .-> B & S & Gd
```

More detail and design trade-offs: [`docs/architecture.md`](docs/architecture.md)

## What this project demonstrates

| Skill | Where |
|---|---|
| Medallion architecture on Lakehouse + Delta | `notebooks/nb_01…nb_03` |
| Incremental, **idempotent** loads (watermarks, `replaceWhere`, `MERGE`) | `nb_00_config`, `nb_01`, `nb_02`, `nb_03` |
| **Config-driven data quality** + quarantine + reconciliation gate | `config/dq_rules.json`, `nb_02`, `nb_04` |
| **SCD Type 2** with atomic `MERGE` | `nb_02_silver_transform` |
| Dimensional modelling, surrogate keys, unknown members, fiscal calendar | `nb_03_gold_star_schema` |
| RFM customer segmentation | `gold.agg_customer_rfm` |
| Orchestration, retries, failure alerts, DQ-gated refresh | `docs/pipeline_design.md` |
| T-SQL analytics (windows, cohorts, gaps & islands) | `sql/` |
| DAX: time intelligence, ranking, RLS | `semantic_model/measures.dax` |
| Delta maintenance (OPTIMIZE / V-Order / VACUUM) | `nb_05_maintenance` |
| Engineering hygiene: tests, CI, source control | `tests/`, `.github/workflows/ci.yml` |

## Repository layout

```
├── data_generator/generate_data.py   # reproducible synthetic data with injected defects
├── config/dq_rules.json              # data-quality rules & table-level checks
├── notebooks/
│   ├── nb_0*.py                      # notebook sources (readable diffs)
│   └── ipynb/                        # generated .ipynb — import these into Fabric
├── sql/                              # SQL endpoint views + interview-style analytics queries
├── semantic_model/measures.dax       # DAX measures + model setup notes
├── docs/                             # architecture, setup guide, pipeline design, interview notes
├── tools/py_to_ipynb.py              # converts notebook sources to importable .ipynb
└── tests/                            # pytest: generator behaviour + static integrity checks
```

## Quick start

```bash
pip install -r requirements.txt
python data_generator/generate_data.py --out sample_output --days 30 --orders-per-day 800
pytest -q
```

Then follow [`docs/setup_guide.md`](docs/setup_guide.md) to create the Lakehouse, upload `sample_output/landing` to
`Files/landing`, import `notebooks/ipynb/*`, and run notebooks 01 → 04.

## Data model

* **Sources** (CSV, partitioned by `ingest_date`): `customers` (weekly change feed), `products`, `stores`, `orders`, `order_items`.
* **Injected defects (~2–3 %):** duplicate orders, NULL customer/product IDs, negative/zero quantities, impossible discounts,
  future-dated orders, unparseable timestamps, inconsistent casing and whitespace.
* **Gold:** `dim_date` (Indian fiscal year), `dim_customer` (SCD2), `dim_product`, `dim_store`, `fact_sales` (order-line grain),
  `agg_daily_sales`, `agg_customer_rfm`.

## Data-quality framework (highlights)

1. Rules live in JSON as SQL predicates (`error` → quarantine, `warn` → flag) — add a rule without touching code.
2. Silver writes rejected rows to `silver.quarantine_<entity>` with the list of broken rules.
3. `nb_04` re-validates Silver, checks uniqueness / SCD2 integrity / orphan keys, reconciles Bronze→Silver row counts and
   Gold→Silver revenue, logs everything to `ops.dq_results`, and **fails the pipeline** if an error-level check fails.

## Testing

`pytest` runs without Spark: generator determinism and defect injection, DQ-config validity, notebook syntax,
and a check that the committed `.ipynb` files match their sources. GitHub Actions runs the same on every push.

## Status & limitations

* The Spark notebooks use Fabric-specific APIs (`notebookutils`, lakehouse schemas, V-Order settings) and need a Fabric
  workspace to execute; CI covers only the static and generator tests.
* Data is synthetic. Streaming ingestion (Eventstream / KQL) is a natural next extension.
* Back-dated customer versions require `full_reload` to re-attribute historical facts (documented trade-off).

## Roadmap
- [x] Add screenshots of the pipeline run, lineage view and Power BI report to `docs/img/`
- [ ] Materialized lake views for Silver → Gold
- [ ] Real-time branch: Eventstream → Eventhouse (KQL) → Data Activator alerts
- [ ] Deployment pipeline (Dev → Test → Prod) with parameterised lakehouse bindings

## Power BI Dashboard Screenshots

The following visuals replicate the **Direct Lake semantic model** dashboards built on the Gold layer. The model uses `dim_date`, `dim_customer` (SCD2), `dim_product`, `dim_store`, and `fact_sales` with DAX measures for time intelligence, RFM segmentation, and row-level security.

### Executive KPIs & Monthly Trend
| KPI Cards | Monthly Sales Trend (with MoM Growth) |
|---|---|
| ![KPI Cards](docs/img/kpi_cards.png) | ![Monthly Sales Trend](docs/img/monthly_sales_trend.png) |

### Category & Regional Analysis
| Sales by Category | Sales by Region |
|---|---|
| ![Category Sales](docs/img/category_sales_horizontal.png) | ![Region Sales](docs/img/region_sales_donut.png) |

### Customer Intelligence
| RFM Segments | Cohort Retention Heatmap |
|---|---|
| ![RFM Segments](docs/img/rfm_segments.png) | ![Cohort Retention](docs/img/cohort_retention.png) |

### Data Quality & Pipeline Monitoring
![Data Quality Dashboard](docs/img/data_quality_dashboard.png)

*Dashboard includes: DQ rule pass/fail summary, injected defect breakdown, quarantine rows by entity, and pipeline stage status*

### Additional Visuals
| Order Status | Channel Distribution | Customer Segments (Pie) |
|---|---|---|
| ![Order Status](docs/img/order_status_dist.png) | ![Channel Distribution](docs/img/channel_dist.png) | ![Customer Segments](docs/img/customer_segments.png) |

| Data Quality Defects | Daily Sales Trend | Sales by Category (Bar) |
|---|---|---|
| ![Data Quality Defects](docs/img/data_quality_defects.png) | ![Daily Sales Trend](docs/img/daily_sales_trend.png) | ![Sales by Category](docs/img/sales_by_category.png) |

## License
MIT — see [LICENSE](LICENSE).
