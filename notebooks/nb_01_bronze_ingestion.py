# %% [markdown]
# # nb_01 — Bronze ingestion (raw, append-only, replayable)
# **Pattern:** landing CSVs (`Files/landing/<entity>/ingest_date=YYYY-MM-DD/`) → Delta tables in `bronze`.
#
# Design decisions
# * **Everything stored as STRING** — Bronze never rejects data because of a type problem; typing happens in Silver.
# * **Lineage columns**: `_source_file`, `_ingest_date`, `_ingest_ts`, `_batch_id`.
# * **Incremental** via a per-entity watermark (`ops.watermarks`), or a single partition via `run_date`.
# * **Idempotent**: re-running a partition replaces only that partition (`replaceWhere`) — no duplicates.
# * `mergeSchema` lets new source columns flow through.

# %% tags=["parameters"]
run_date = ""          # "" = process every new partition; "2026-01-15" = (re)process just that partition
full_reload = False    # True = ignore watermarks and reload everything found in landing

# %%
# MAGIC %run nb_00_config

# %%
run_date = (run_date or "").strip()
full_reload = as_bool(full_reload)


def landing_partitions(entity: str) -> list:
    """List ingest_date partitions present in the landing zone for an entity."""
    try:
        entries = notebookutils.fs.ls(f"{LANDING_ROOT}/{entity}")  # noqa: F821  (preloaded in Fabric)
    except Exception:
        return []
    return sorted(
        e.name.rstrip("/").split("=", 1)[1] for e in entries if e.name.startswith("ingest_date=")
    )


summary = []
for entity in ENTITIES:
    partitions = landing_partitions(entity)
    last = None if full_reload else get_watermark("bronze", entity)

    if run_date:
        todo = [p for p in partitions if p == run_date]
    else:
        todo = [p for p in partitions if last is None or p > last]

    if not todo:
        print(f"[{entity}] nothing to load (watermark={last})")
        continue

    paths = [f"{LANDING_ROOT}/{entity}/ingest_date={p}/{entity}.csv" for p in todo]
    raw = (
        spark.read.option("header", True)
        .option("inferSchema", False)          # keep everything as string in Bronze
        .option("mode", "PERMISSIVE")
        .csv(paths)
    )

    df = (
        raw.withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingest_date", F.regexp_extract("_source_file", r"ingest_date=(\d{4}-\d{2}-\d{2})", 1))
        .withColumn("_ingest_ts", F.current_timestamp())
        .withColumn("_batch_id", F.lit(BATCH_ID))
    )

    table = f"bronze.{entity}"
    replace_partitions(df, table, "_ingest_date", todo)

    loaded = spark.table(table).filter(F.col("_ingest_date").isin(todo)).count()
    if not run_date:
        set_watermark("bronze", entity, max(todo))
    log_run("bronze", entity, "SUCCESS", rows_in=loaded, rows_out=loaded, rows_rejected=0,
            message=f"partitions={todo[0]}..{todo[-1]} ({len(todo)})")
    summary.append((entity, len(todo), loaded))
    print(f"[{entity}] loaded {loaded:,} rows from {len(todo)} partition(s) -> {table}")

# %%
display(spark.createDataFrame(summary, "entity string, partitions long, rows long")) if summary else print("No new data.")
