# %% [markdown]
# # nb_05 — Delta table maintenance
# Scheduled weekly (separately from the daily load).
# * `OPTIMIZE ... VORDER` compacts small files and applies V-Order for fast Direct Lake / SQL endpoint reads.
# * `VACUUM` removes unreferenced files older than the retention window (default 7 days = 168 h).
# * Prints table history so you can see what the maintenance did.

# %% tags=["parameters"]
retain_hours = 168

# %%
# MAGIC %run nb_00_config

# %%
retain_hours = int(retain_hours)
TABLES = [
    "silver.orders", "silver.order_items", "silver.customers_scd2", "silver.products", "silver.stores",
    "gold.fact_sales", "gold.dim_customer", "gold.dim_product", "gold.dim_store", "gold.dim_date",
    "gold.agg_daily_sales", "gold.agg_customer_rfm",
]

for t in TABLES:
    if not spark.catalog.tableExists(t):
        continue
    try:
        spark.sql(f"OPTIMIZE {t} VORDER")
    except Exception:
        spark.sql(f"OPTIMIZE {t}")  # fall back if VORDER syntax isn't available on this runtime
    spark.sql(f"VACUUM {t} RETAIN {retain_hours} HOURS")
    print(f"maintained {t}")

# %%
display(
    spark.sql("DESCRIBE HISTORY gold.fact_sales")
    .select("version", "timestamp", "operation", "operationMetrics")
    .orderBy(F.col("version").desc())
    .limit(10)
)
