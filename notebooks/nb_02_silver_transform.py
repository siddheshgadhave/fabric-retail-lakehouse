# %% [markdown]
# # nb_02 — Silver: typed, cleaned, validated, de-duplicated
#
# | Entity | Pattern |
# |---|---|
# | `orders`, `order_items` | type-cast → standardise → **config-driven DQ** → dedupe (latest wins) → `MERGE` upsert |
# | `products`, `stores` | SCD Type 1 (overwrite attributes) via `MERGE` |
# | `customers` | **SCD Type 2** history (`silver.customers_scd2`) |
#
# Rows failing an `error` rule go to `silver.quarantine_<entity>` together with the list of rules they broke,
# so nothing is silently dropped and bad data can be triaged / replayed. `warn` rules only flag the row.

# %% tags=["parameters"]
run_date = ""
full_reload = False

# %%
# MAGIC %run nb_00_config

# %%
run_date = (run_date or "").strip()
full_reload = as_bool(full_reload)
RULES = load_dq_config()["entities"]

CHANNEL_MAP = {"in-store": "In-Store", "online": "Online", "mobile app": "Mobile App"}
channel_map_col = F.create_map(*[F.lit(x) for kv in CHANNEL_MAP.items() for x in kv])


def new_partitions(entity: str) -> list:
    """Bronze partitions not yet processed by Silver (or the single run_date)."""
    all_parts = sorted(
        r[0] for r in spark.table(f"bronze.{entity}").select("_ingest_date").distinct().collect()
    )
    if run_date:
        return [p for p in all_parts if p == run_date]
    last = None if full_reload else get_watermark("silver", entity)
    return [p for p in all_parts if last is None or p > last]


def apply_dq(df, entity: str):
    """Split a typed DataFrame into (valid, quarantined) using the JSON rules; collect warnings on valid rows."""
    rules = RULES.get(entity, [])
    errors = [r for r in rules if r["severity"] == "error"]
    warns = [r for r in rules if r["severity"] == "warn"]

    def failed(rs):
        # NULL predicate result counts as a failure. Passing rules yield NULL and are filtered out.
        arr = F.array(*[F.when(~F.coalesce(F.expr(r["expr"]), F.lit(False)), F.lit(r["name"])) for r in rs]) \
            if rs else F.array().cast("array<string>")
        return F.filter(arr, lambda x: x.isNotNull())

    flagged = df.withColumn("_dq_failed_rules", failed(errors)).withColumn("_dq_warnings", failed(warns))
    valid = flagged.filter(F.size("_dq_failed_rules") == 0).drop("_dq_failed_rules")
    bad = flagged.filter(F.size("_dq_failed_rules") > 0)
    return valid, bad


def latest_per_key(df, keys: list):
    w = Window.partitionBy(*keys).orderBy(F.col("_ingest_ts").desc(), F.col("_ingest_date").desc())
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def finish(entity, parts, rows_in, rows_ok, bad_df):
    n_bad = bad_df.count() if bad_df is not None else 0
    if bad_df is not None:
        # Replace every processed partition, even when no rows are rejected.
        # This removes stale quarantine rows when a previously bad record is corrected.
        quarantine_batch = bad_df.withColumn("_quarantined_at", F.current_timestamp())
        replace_partitions(quarantine_batch, f"silver.quarantine_{entity}", "_ingest_date", parts)
        if n_bad > 0:
            by_rule = (bad_df.select(F.explode("_dq_failed_rules").alias("rule")).groupBy("rule").count().collect())
            log_dq([("silver", entity, r["rule"], "error", float(r["count"]), None, None) for r in by_rule])
    if not run_date:
        set_watermark("silver", entity, max(parts))
    log_run("silver", entity, "SUCCESS", rows_in=rows_in, rows_out=rows_ok, rows_rejected=n_bad,
            message=f"partitions={parts[0]}..{parts[-1]}")
    print(f"[{entity}] in={rows_in:,} valid={rows_ok:,} quarantined={n_bad:,}")


# %% [markdown]
# ## Orders

# %%
parts = new_partitions("orders")
if parts:
    b = spark.table("bronze.orders").filter(F.col("_ingest_date").isin(parts))
    typed = b.select(
        clean_str("order_id").alias("order_id"),
        clean_str("customer_id").alias("customer_id"),
        clean_str("store_id").alias("store_id"),
        F.to_timestamp(F.trim("order_ts"), "yyyy-MM-dd HH:mm:ss").alias("order_ts"),
        F.upper(F.trim("status")).alias("status"),
        clean_str("payment_method").alias("payment_method"),
        channel_map_col[F.lower(F.trim("channel"))].alias("channel"),
        "_ingest_date", "_ingest_ts",
    ).withColumn("order_date", F.to_date("order_ts"))

    valid, bad = apply_dq(typed, "orders")
    # Dedupe AFTER quality split so a clean copy of a key wins over a dirty re-delivery.
    deduped = latest_per_key(valid, ["order_id"])
    upsert_delta(deduped, "silver.orders", ["order_id"])
    finish("orders", parts, typed.count(), deduped.count(), bad)
else:
    print("[orders] nothing new")

# %% [markdown]
# ## Order items

# %%
parts = new_partitions("order_items")
if parts:
    b = spark.table("bronze.order_items").filter(F.col("_ingest_date").isin(parts))
    typed = b.select(
        clean_str("order_item_id").alias("order_item_id"),
        clean_str("order_id").alias("order_id"),
        clean_str("product_id").alias("product_id"),
        F.col("quantity").cast("int").alias("quantity"),
        F.col("unit_price").cast("decimal(12,2)").alias("unit_price"),
        F.col("discount_pct").cast("decimal(5,2)").alias("discount_pct"),
        "_ingest_date", "_ingest_ts",
    )
    valid, bad = apply_dq(typed, "order_items")
    deduped = latest_per_key(valid, ["order_item_id"])
    upsert_delta(deduped, "silver.order_items", ["order_item_id"])
    finish("order_items", parts, typed.count(), deduped.count(), bad)
else:
    print("[order_items] nothing new")

# %% [markdown]
# ## Products & Stores (SCD Type 1)

# %%
parts = new_partitions("products")
if parts:
    b = spark.table("bronze.products").filter(F.col("_ingest_date").isin(parts))
    typed = b.select(
        clean_str("product_id").alias("product_id"), clean_str("sku").alias("sku"),
        clean_str("product_name").alias("product_name"), clean_str("category").alias("category"),
        clean_str("subcategory").alias("subcategory"), clean_str("brand").alias("brand"),
        F.col("unit_cost").cast("decimal(12,2)").alias("unit_cost"),
        F.col("list_price").cast("decimal(12,2)").alias("list_price"),
        "_ingest_date", "_ingest_ts",
    )
    valid, bad = apply_dq(typed, "products")
    deduped = latest_per_key(valid, ["product_id"])
    upsert_delta(deduped, "silver.products", ["product_id"])
    finish("products", parts, typed.count(), deduped.count(), bad)

parts = new_partitions("stores")
if parts:
    b = spark.table("bronze.stores").filter(F.col("_ingest_date").isin(parts))
    typed = b.select(
        clean_str("store_id").alias("store_id"), clean_str("store_name").alias("store_name"),
        clean_str("city").alias("city"), clean_str("state").alias("state"),
        clean_str("region").alias("region"), clean_str("store_type").alias("store_type"),
        F.to_date("open_date").alias("open_date"),
        "_ingest_date", "_ingest_ts",
    )
    valid, bad = apply_dq(typed, "stores")
    deduped = latest_per_key(valid, ["store_id"])
    upsert_delta(deduped, "silver.stores", ["store_id"])
    finish("stores", parts, typed.count(), deduped.count(), bad)

# %% [markdown]
# ## Customers — SCD Type 2
# Each ingest partition is applied **in order**. A customer gets a new version only when a tracked attribute
# (`city`, `state`, `segment`) changes, detected with a row hash. The classic two-row-per-change `MERGE`
# trick closes the old version and inserts the new one in a single atomic statement.
# First-ever versions are valid from `1900-01-01` so facts can never be orphaned by a late-arriving dimension row.

# %%
T_SCD2 = "silver.customers_scd2"
parts = new_partitions("customers")
total_in = total_ok = 0
all_bad = None

for d in parts:  # chronological
    b = spark.table("bronze.customers").filter(F.col("_ingest_date") == d)
    typed = b.select(
        clean_str("customer_id").alias("customer_id"),
        clean_str("first_name").alias("first_name"), clean_str("last_name").alias("last_name"),
        F.lower(F.trim("email")).alias("email"),
        clean_str("city").alias("city"), clean_str("state").alias("state"),
        clean_str("segment").alias("segment"),
        F.to_date("signup_date").alias("signup_date"),
        "_ingest_date", "_ingest_ts",
    )
    valid, bad = apply_dq(typed, "customers")
    src = latest_per_key(valid, ["customer_id"]).withColumn(
        "row_hash", F.sha2(F.concat_ws("||", "city", "state", "segment"), 256)
    )
    total_in += typed.count()
    total_ok += src.count()
    all_bad = bad if all_bad is None else all_bad.unionByName(bad)

    if not spark.catalog.tableExists(T_SCD2):
        (src.withColumn("effective_from", F.lit("1900-01-01").cast("date"))
            .withColumn("effective_to", F.lit(None).cast("date"))
            .withColumn("is_current", F.lit(True))
            .write.format("delta").saveAsTable(T_SCD2))
        continue

    cur = DeltaTable.forName(spark, T_SCD2).toDF().filter("is_current").select(
        "customer_id", F.col("row_hash").alias("cur_hash")
    )
    changes = (
        src.join(cur, "customer_id", "left")
        .where("cur_hash IS NULL OR cur_hash <> row_hash")
        .withColumn(
            "effective_from",
            F.when(F.col("cur_hash").isNull(), F.lit("1900-01-01").cast("date")).otherwise(F.lit(d).cast("date")),
        )
        .drop("cur_hash")
    )
    # Copy 1 (merge_key = customer_id) closes the existing current row.
    # Copy 2 (merge_key = NULL) never matches, so it is inserted as the new current version.
    existing_changed = changes.join(cur.select("customer_id"), "customer_id", "inner")
    staged = existing_changed.withColumn("merge_key", F.col("customer_id")).unionByName(
        changes.withColumn("merge_key", F.lit(None).cast("string"))
    )
    cols = [c for c in changes.columns]
    (
        DeltaTable.forName(spark, T_SCD2).alias("t")
        .merge(staged.alias("s"), "t.customer_id = s.merge_key AND t.is_current = true")
        .whenMatchedUpdate(set={"is_current": F.lit(False), "effective_to": F.col("s.effective_from")})
        .whenNotMatchedInsert(values={
            **{c: F.col(f"s.{c}") for c in cols},
            "effective_to": F.lit(None).cast("date"),
            "is_current": F.lit(True),
        })
        .execute()
    )
    print(f"[customers] {d}: {changes.count():,} new/changed versions")

if parts:
    finish("customers", parts, total_in, total_ok, all_bad)
else:
    print("[customers] nothing new")

# %%
for t in ["silver.orders", "silver.order_items", "silver.products", "silver.stores", T_SCD2]:
    if spark.catalog.tableExists(t):
        print(f"{t:<28} {spark.table(t).count():>10,} rows")
