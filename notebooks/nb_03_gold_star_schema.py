# %% [markdown]
# # nb_03 — Gold: star schema for BI (Direct Lake friendly)
#
# **Grain of `fact_sales`: one row per order line.**
#
# | Table | Notes |
# |---|---|
# | `dim_date` | generated calendar 2024-2030, includes **Indian fiscal year (Apr–Mar)** |
# | `dim_customer` | SCD2 versions; surrogate key = hash(customer_id, valid_from) |
# | `dim_product`, `dim_store` | surrogate key = hash(natural key) |
# | `fact_sales` | incremental `MERGE`, as-of join to the customer version valid on the order date |
# | `agg_daily_sales` | pre-aggregated for fast dashboards |
# | `agg_customer_rfm` | Recency / Frequency / Monetary scoring and segments |
#
# Every dimension carries an **unknown member (`-1`)** so facts never drop rows because of a missing dimension.

# %% tags=["parameters"]
full_reload = False

# %%
# MAGIC %run nb_00_config

# %%
full_reload = as_bool(full_reload)
UNKNOWN_SK = -1


def with_unknown(dim_df, unknown_values: dict, sk_col: str):
    """Append an 'unknown member' row (sk = -1) to a dimension."""
    row = spark.range(1).select(F.lit(UNKNOWN_SK).cast("long").alias(sk_col))
    for c, v in unknown_values.items():
        row = row.withColumn(c, F.lit(v))
    return dim_df.unionByName(row, allowMissingColumns=True)


# %% [markdown]
# ## Dimensions (full rebuild — small & cheap)

# %%
# ---- dim_date ----
dim_date = (
    spark.sql("SELECT explode(sequence(to_date('2024-01-01'), to_date('2030-12-31'), interval 1 day)) AS date")
    .withColumn("date_key", F.date_format("date", "yyyyMMdd").cast("int"))
    .withColumn("year", F.year("date"))
    .withColumn("quarter", F.quarter("date"))
    .withColumn("month", F.month("date"))
    .withColumn("month_name", F.date_format("date", "MMMM"))
    .withColumn("year_month", F.date_format("date", "yyyy-MM"))
    .withColumn("day", F.dayofmonth("date"))
    .withColumn("day_of_week", F.dayofweek("date"))
    .withColumn("day_name", F.date_format("date", "EEEE"))
    .withColumn("week_of_year", F.weekofyear("date"))
    .withColumn("is_weekend", F.dayofweek("date").isin(1, 7))
    # Indian fiscal year runs April -> March; fiscal_year = calendar year in which the FY ends.
    .withColumn("fiscal_year", F.when(F.month("date") >= 4, F.year("date") + 1).otherwise(F.year("date")))
    .withColumn("fiscal_quarter", (((F.month("date") + 8) % 12) / 3).cast("int") + 1)
    .select("date_key", "date", "year", "quarter", "month", "month_name", "year_month", "day",
            "day_of_week", "day_name", "week_of_year", "is_weekend", "fiscal_year", "fiscal_quarter")
)
dim_date.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("gold.dim_date")

# ---- dim_customer (SCD2) ----
dim_customer = spark.table("silver.customers_scd2").select(
    F.xxhash64("customer_id", F.col("effective_from").cast("string")).alias("customer_sk"),
    "customer_id", "first_name", "last_name", "email", "city", "state", "segment", "signup_date",
    F.col("effective_from").alias("valid_from"), F.col("effective_to").alias("valid_to"), "is_current",
)
dim_customer = with_unknown(
    dim_customer,
    {"customer_id": "UNKNOWN", "first_name": "Unknown", "last_name": "Unknown", "segment": "Unknown",
     "valid_from": None, "is_current": True},
    "customer_sk",
)
dim_customer.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("gold.dim_customer")

# ---- dim_product ----
dim_product = spark.table("silver.products").select(
    F.xxhash64("product_id").alias("product_sk"),
    "product_id", "sku", "product_name", "category", "subcategory", "brand", "unit_cost", "list_price",
)
dim_product = with_unknown(
    dim_product, {"product_id": "UNKNOWN", "product_name": "Unknown", "category": "Unknown",
                  "subcategory": "Unknown", "brand": "Unknown"}, "product_sk")
dim_product.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("gold.dim_product")

# ---- dim_store ----
dim_store = spark.table("silver.stores").select(
    F.xxhash64("store_id").alias("store_sk"),
    "store_id", "store_name", "city", "state", "region", "store_type", "open_date",
)
dim_store = with_unknown(
    dim_store, {"store_id": "UNKNOWN", "store_name": "Unknown", "city": "Unknown", "state": "Unknown",
                "region": "Unknown", "store_type": "Unknown"}, "store_sk")
dim_store.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("gold.dim_store")
print("Dimensions rebuilt.")

# %% [markdown]
# ## fact_sales — incremental
# Orders **or** items changed since the last gold watermark select the affected `order_id`s; only those orders are
# rebuilt and merged on `order_item_id`. This handles late-arriving items for an order that was loaded earlier.
# *Known limitation (documented trade-off):* a back-dated customer version does not retro-actively re-attribute
# historical facts — that would need a targeted reload (`full_reload = True`).

# %%
o_all = spark.table("silver.orders")
i_all = spark.table("silver.order_items")

new_wm_row = (
    o_all.select(F.max("_ingest_ts").alias("m")).unionByName(i_all.select(F.max("_ingest_ts").alias("m")))
    .agg(F.max("m")).first()
)
new_wm = new_wm_row[0]

wm = None if full_reload else get_watermark("gold", "fact_sales")
if wm:
    wm_ts = F.lit(wm).cast("timestamp")
    changed_ids = (
        o_all.filter(F.col("_ingest_ts") > wm_ts).select("order_id")
        .union(i_all.filter(F.col("_ingest_ts") > wm_ts).select("order_id"))
        .distinct()
    )
    o = o_all.join(changed_ids, "order_id", "inner")
    i = i_all.join(changed_ids, "order_id", "inner")
else:
    o, i = o_all, i_all

cust_hist = spark.table("gold.dim_customer").filter("customer_sk <> -1").select(
    "customer_sk", F.col("customer_id").alias("c_customer_id"), "valid_from", "valid_to"
)
prod = spark.table("gold.dim_product").filter("product_sk <> -1").select(
    "product_sk", F.col("product_id").alias("p_product_id"), "unit_cost"
)
store = spark.table("gold.dim_store").filter("store_sk <> -1").select("store_sk", F.col("store_id").alias("s_store_id"))

lines = (
    i.alias("i").join(o.alias("o"), F.col("i.order_id") == F.col("o.order_id"), "inner")
    .join(
        cust_hist.alias("c"),
        (F.col("o.customer_id") == F.col("c.c_customer_id"))
        & (F.col("o.order_date") >= F.col("c.valid_from"))
        & (F.col("o.order_date") < F.coalesce(F.col("c.valid_to"), F.lit("9999-12-31").cast("date"))),
        "left",
    )
    .join(prod.alias("p"), F.col("i.product_id") == F.col("p.p_product_id"), "left")
    .join(store.alias("s"), F.col("o.store_id") == F.col("s.s_store_id"), "left")
)

gross = (F.col("i.quantity") * F.col("i.unit_price")).cast("decimal(14,2)")
discount = F.round(gross * F.col("i.discount_pct") / 100, 2).cast("decimal(14,2)")

fact = lines.select(
    F.col("i.order_item_id").alias("order_item_id"),
    F.col("i.order_id").alias("order_id"),
    F.col("o.order_date").alias("order_date"),
    F.date_format("o.order_date", "yyyyMMdd").cast("int").alias("date_key"),
    F.col("o.order_ts").alias("order_ts"),
    F.col("o.customer_id").alias("customer_id"),            # degenerate natural key (used for RFM)
    F.coalesce(F.col("c.customer_sk"), F.lit(UNKNOWN_SK)).alias("customer_sk"),
    F.coalesce(F.col("p.product_sk"), F.lit(UNKNOWN_SK)).alias("product_sk"),
    F.coalesce(F.col("s.store_sk"), F.lit(UNKNOWN_SK)).alias("store_sk"),
    F.col("o.channel").alias("channel"),
    F.col("o.payment_method").alias("payment_method"),
    F.col("o.status").alias("order_status"),
    F.col("i.quantity").alias("quantity"),
    F.col("i.unit_price").alias("unit_price"),
    F.col("i.discount_pct").alias("discount_pct"),
    gross.alias("gross_amount"),
    discount.alias("discount_amount"),
    (gross - discount).alias("net_amount"),
    (F.col("i.quantity") * F.coalesce(F.col("p.unit_cost"), F.lit(0))).cast("decimal(14,2)").alias("cost_amount"),
    (F.col("o.status") == "CANCELLED").alias("is_cancelled"),
    (F.col("o.status") == "RETURNED").alias("is_returned"),
    F.current_timestamp().alias("_loaded_at"),
).withColumn("gross_margin", (F.col("net_amount") - F.col("cost_amount")).cast("decimal(14,2)"))

if full_reload or not spark.catalog.tableExists("gold.fact_sales"):
    fact.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("gold.fact_sales")
else:
    upsert_delta(fact, "gold.fact_sales", ["order_item_id"])

if new_wm is not None:
    set_watermark("gold", "fact_sales", new_wm.isoformat())
n = spark.table("gold.fact_sales").count()
log_run("gold", "fact_sales", "SUCCESS", rows_out=n, message=f"incremental={bool(wm)}")
print(f"gold.fact_sales rows: {n:,}")

# %% [markdown]
# ## Aggregates

# %%
f = spark.table("gold.fact_sales").filter(~F.col("is_cancelled"))
p = spark.table("gold.dim_product").select("product_sk", "category")

agg_daily = (
    f.join(p, "product_sk", "left")
    .groupBy("date_key", "order_date", "store_sk", "category", "channel")
    .agg(
        F.countDistinct("order_id").alias("orders"),
        F.sum("quantity").alias("units"),
        F.sum("gross_amount").alias("gross_sales"),
        F.sum("discount_amount").alias("discounts"),
        F.sum("net_amount").alias("net_sales"),
        F.sum("gross_margin").alias("gross_margin"),
    )
)
agg_daily.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("gold.agg_daily_sales")

# ---- RFM ----
snapshot = f.agg(F.max("order_date")).first()[0]
rfm = (
    f.filter(F.col("customer_id") != "UNKNOWN")
    .groupBy("customer_id")
    .agg(
        F.datediff(F.lit(snapshot), F.max("order_date")).alias("recency_days"),
        F.countDistinct("order_id").alias("frequency"),
        F.sum("net_amount").alias("monetary"),
    )
    .withColumn("r_score", F.ntile(5).over(Window.orderBy(F.col("recency_days").desc())))
    .withColumn("f_score", F.ntile(5).over(Window.orderBy(F.col("frequency").asc())))
    .withColumn("m_score", F.ntile(5).over(Window.orderBy(F.col("monetary").asc())))
    .withColumn(
        "rfm_segment",
        F.when((F.col("r_score") >= 4) & (F.col("f_score") >= 4), "Champions")
        .when(F.col("f_score") >= 4, "Loyal")
        .when((F.col("r_score") <= 2) & (F.col("f_score") >= 3), "At Risk")
        .when((F.col("r_score") >= 4) & (F.col("f_score") <= 2), "New / Promising")
        .when(F.col("r_score") <= 2, "Hibernating")
        .otherwise("Potential Loyalists"),
    )
    .withColumn("snapshot_date", F.lit(snapshot))
)
rfm.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("gold.agg_customer_rfm")
print("Aggregates rebuilt. RFM snapshot:", snapshot)
