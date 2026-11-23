# Architecture

## End-to-end flow

```mermaid
flowchart LR
    subgraph SRC["Sources (simulated)"]
        G["data_generator<br/>CSV drops per day"]
    end

    subgraph LH["Fabric Lakehouse  (lh_retail)"]
        L["Files/landing/<entity>/ingest_date=…"]
        B["bronze.*<br/>raw strings + lineage"]
        S["silver.*<br/>typed · validated · deduped<br/>SCD2 customers"]
        Q["silver.quarantine_*<br/>rejected rows + reasons"]
        Gd["gold.*<br/>star schema + aggregates"]
        O["ops.*<br/>watermarks · run log · DQ results"]
    end

    subgraph SERVE["Serving"]
        SQL["SQL analytics endpoint<br/>views & ad-hoc SQL"]
        SM["Direct Lake semantic model<br/>DAX measures"]
        PBI["Power BI report"]
    end

    G --> L --> B --> S --> Gd
    S --> Q
    B -. watermark .-> O
    S -. DQ metrics .-> O
    Gd --> SQL
    Gd --> SM --> PBI
    O --> PBI

    P["Data Factory pipeline<br/>pl_retail_daily_load"] -. orchestrates .-> B
    P -. orchestrates .-> S
    P -. orchestrates .-> Gd
    P -. "DQ gate (fails run)" .-> O
```

## Layer contracts

| Layer | Grain / key | Guarantees | Write pattern |
|---|---|---|---|
| **Landing** | files per `ingest_date` | immutable raw files | n/a (source drops) |
| **Bronze** | 1 row per source row | no data loss; all columns STRING; lineage columns | `replaceWhere` on `_ingest_date` → idempotent re-runs |
| **Silver** | business key (`order_id`, `order_item_id`, …) | typed, standardised, de-duplicated, passes all `error` DQ rules | `MERGE` upsert; SCD2 `MERGE` for customers |
| **Quarantine** | 1 row per rejected row | keeps `_dq_failed_rules` so rejects are triaged, never lost | `replaceWhere` on `_ingest_date` |
| **Gold** | `fact_sales` = order line | conformed dimensions, unknown member `-1`, no orphan keys | incremental `MERGE` on `order_item_id` |
| **Ops** | run / check | audit trail of every load and DQ check | append |

## Star schema

```mermaid
erDiagram
    fact_sales }o--|| dim_date     : date_key
    fact_sales }o--|| dim_customer : customer_sk
    fact_sales }o--|| dim_product  : product_sk
    fact_sales }o--|| dim_store    : store_sk

    fact_sales {
        string order_item_id PK
        string order_id
        int    date_key FK
        long   customer_sk FK
        long   product_sk FK
        long   store_sk FK
        int    quantity
        decimal gross_amount
        decimal discount_amount
        decimal net_amount
        decimal cost_amount
        decimal gross_margin
        bool   is_cancelled
        bool   is_returned
    }
    dim_customer {
        long   customer_sk PK
        string customer_id
        string segment
        string city
        date   valid_from
        date   valid_to
        bool   is_current
    }
    dim_product { long product_sk PK  string category  string brand }
    dim_store   { long store_sk PK    string region    string store_type }
    dim_date    { int date_key PK     int fiscal_year  bool is_weekend }
```

## Key design decisions & trade-offs

| Decision | Why | Trade-off / alternative |
|---|---|---|
| Bronze stores everything as STRING | A type problem in the source must never lose or block data | More storage/CPU in Silver; schema-on-read tools could infer types instead |
| Config-driven DQ (`dq_rules.json`) | Rules change without code changes; same rules used to quarantine *and* to regression-test Silver | SQL strings in JSON are not type-checked — mitigated by static tests in CI |
| Quarantine instead of dropping | Auditable; allows replay after a source fix | Extra tables to monitor |
| Dedupe **after** DQ split | A clean copy of a key beats a dirty re-delivery | Slightly more compute |
| SCD2 via two-copy `MERGE` | Closes old row and inserts new version atomically in one statement | Needs the staged-union trick; harder to read than two statements |
| First customer version valid from `1900-01-01` | Facts can never be orphaned by a late dimension row | A customer's "real" start is kept separately in `signup_date` |
| Surrogate keys via `xxhash64` | Deterministic, no identity-column coordination, parallel-safe | Tiny theoretical collision risk; a sequence/identity key is the strict alternative |
| Unknown member `-1` | Fact loads never fail on missing dimensions; BI shows "Unknown" explicitly | Needs a DQ check so `-1` doesn't hide real problems (included) |
| Incremental fact by affected `order_id` | Handles late-arriving items for already-loaded orders | Back-dated customer versions need a `full_reload` |
| Gold written with V-Order | Fastest reads for Direct Lake / SQL endpoint | Slightly slower writes |
| Single lakehouse with schemas | Simple, one security boundary, easy cross-layer lineage | Large orgs often split into one lakehouse (or workspace) per layer for isolation |

## Scaling notes (what would change at 100× volume)
* Partition `fact_sales` by `order_date` (month) once it exceeds ~tens of GB; keep files ≥ 128 MB after `OPTIMIZE`.
* Move Bronze ingestion from CSV copy to **Eventstream / mirroring / shortcuts** depending on the source.
* Replace the per-partition Python loop for SCD2 with a single windowed batch when history is loaded in bulk.
* Add Z-order / liquid-clustering style layouts on high-cardinality filter columns used by the SQL endpoint.
* Use **materialized lake views** to declare Silver→Gold transformations and let the platform manage refresh and
  data-quality constraints (a natural v2 of this project).
