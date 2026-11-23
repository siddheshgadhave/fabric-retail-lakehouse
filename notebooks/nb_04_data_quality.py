# %% [markdown]
# # nb_04 — Data-quality gate
# Runs after Gold. Two kinds of checks, both defined in `Files/config/dq_rules.json`:
# 1. **Entity rules re-validated on Silver** — regression guard: Silver must contain *zero* rows violating an `error` rule.
# 2. **Table-level checks** — uniqueness, SCD2 integrity, bronze→silver reconciliation, orphan foreign keys, and a
#    gold-vs-silver revenue reconciliation.
#
# Every result is appended to `ops.dq_results`. If any `error`-severity check fails the notebook **raises**,
# which fails the pipeline activity and triggers the alert branch.

# %% tags=["parameters"]
fail_on_error = True

# %%
# MAGIC %run nb_00_config

# %%
import operator

fail_on_error = as_bool(fail_on_error)
cfg = load_dq_config()
OPS = {"<=": operator.le, "<": operator.lt, ">=": operator.ge, ">": operator.gt, "==": operator.eq}

SILVER_TABLE = {
    "orders": "silver.orders",
    "order_items": "silver.order_items",
    "customers": "silver.customers_scd2",
    "products": "silver.products",
    "stores": "silver.stores",
}

results = []  # (stage, entity, check_name, severity, metric, threshold, passed)

# ---- 1. Re-validate entity rules on Silver ----
for entity, rules in cfg["entities"].items():
    table = SILVER_TABLE[entity]
    if not spark.catalog.tableExists(table):
        continue
    df = spark.table(table)
    for r in rules:
        failing = df.filter(~F.coalesce(F.expr(r["expr"]), F.lit(False))).count()
        # 'warn' rules legitimately keep rows in Silver, so only 'error' rules must be 0.
        passed = (failing == 0) if r["severity"] == "error" else True
        results.append(("silver_validate", entity, r["name"], r["severity"], float(failing), 0.0, passed))

# ---- 2. Table-level checks ----
for c in cfg["checks"]:
    try:
        metric = float(spark.sql(c["sql"]).first()[0] or 0)
        passed = OPS[c["operator"]](metric, c["threshold"])
    except Exception as e:  # a check that cannot run is a failed check, not a skipped one
        print(f"!! check '{c['name']}' could not run: {e}")
        metric, passed = float("nan"), False
    results.append(("table_check", None, c["name"], c["severity"], metric, float(c["threshold"]), passed))

log_dq(results)

# %%
report = spark.createDataFrame(
    [(r[0], r[1], r[2], r[3], r[4], r[5], r[6]) for r in results],
    "stage string, entity string, check_name string, severity string, metric double, threshold double, passed boolean",
)
display(report.orderBy("passed", "severity"))

failed_errors = [r for r in results if r[3] == "error" and r[6] is False]
failed_warns = [r for r in results if r[3] == "warn" and r[6] is False]
print(f"checks run: {len(results)} | failed errors: {len(failed_errors)} | failed warnings: {len(failed_warns)}")

if failed_errors and fail_on_error:
    names = ", ".join(r[2] for r in failed_errors)
    log_run("dq_gate", None, "FAILED", message=names)
    raise Exception(f"Data-quality gate FAILED: {names}")
log_run("dq_gate", None, "SUCCESS", message=f"{len(results)} checks, {len(failed_warns)} warnings")
