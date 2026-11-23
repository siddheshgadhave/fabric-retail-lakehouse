# %% [markdown]
# # nb_00_config — shared configuration & helpers
# Imported by every other notebook with `%run nb_00_config`.
#
# **Contents**
# * Spark session settings (parser policy, V-Order for Direct Lake friendly files)
# * Lakehouse schema bootstrap (`bronze`, `silver`, `gold`, `ops`)
# * Operational helpers: watermarks, run log, DQ result log
# * Reusable Delta helpers: `upsert_delta`, `replace_partitions`

# %%
import json
import uuid
from datetime import datetime

from delta.tables import DeltaTable
from pyspark.sql import Window
from pyspark.sql import functions as F

# ---- Paths (relative to the default Lakehouse attached to the notebook) ----
LANDING_ROOT = "Files/landing"
DQ_CONFIG_PATH = "Files/config/dq_rules.json"

ENTITIES = ["customers", "products", "stores", "orders", "order_items"]
LAYERS = ["bronze", "silver", "gold", "ops"]

# ---- Spark settings ----
# Make invalid timestamps become NULL (so DQ rules can quarantine them) instead of failing the job.
spark.conf.set("spark.sql.legacy.timeParserPolicy", "CORRECTED")
# V-Order improves read performance for Direct Lake / SQL endpoint. Verify the exact config name for your runtime
# in the Fabric docs ("Delta Lake table optimization and V-Order").
spark.conf.set("spark.sql.parquet.vorder.default", "true")
# Let new columns in source files flow into Bronze without breaking the load.
spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", "true")

BATCH_ID = datetime.utcnow().strftime("%Y%m%dT%H%M%S") + "-" + uuid.uuid4().hex[:6]


def ensure_schemas():
    """Create the medallion schemas (requires a schema-enabled Lakehouse)."""
    for s in LAYERS:
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {s}")


def as_bool(value) -> bool:
    """Pipeline parameters can arrive as 'true'/'True'/True — normalise."""
    return str(value).strip().lower() in ("true", "1", "yes")


# ---------------------------------------------------------------------------------------
# Watermarks — remember the last partition / timestamp processed by each stage
# ---------------------------------------------------------------------------------------
WATERMARK_TABLE = "ops.watermarks"


def get_watermark(stage: str, entity: str):
    if not spark.catalog.tableExists(WATERMARK_TABLE):
        return None
    row = (
        spark.table(WATERMARK_TABLE)
        .filter((F.col("stage") == stage) & (F.col("entity") == entity))
        .select("watermark_value")
        .first()
    )
    return row[0] if row else None


def set_watermark(stage: str, entity: str, value: str):
    df = spark.createDataFrame(
        [(stage, entity, str(value), datetime.utcnow())],
        "stage string, entity string, watermark_value string, updated_at timestamp",
    )
    if not spark.catalog.tableExists(WATERMARK_TABLE):
        df.write.format("delta").saveAsTable(WATERMARK_TABLE)
        return
    (
        DeltaTable.forName(spark, WATERMARK_TABLE)
        .alias("t")
        .merge(df.alias("s"), "t.stage = s.stage AND t.entity = s.entity")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )


# ---------------------------------------------------------------------------------------
# Run log & DQ log
# ---------------------------------------------------------------------------------------
def log_run(stage, entity, status, rows_in=None, rows_out=None, rows_rejected=None, message=""):
    df = spark.createDataFrame(
        [(BATCH_ID, stage, entity, status, rows_in, rows_out, rows_rejected, message, datetime.utcnow())],
        "batch_id string, stage string, entity string, status string, rows_in long, rows_out long, "
        "rows_rejected long, message string, logged_at timestamp",
    )
    df.write.format("delta").mode("append").saveAsTable("ops.pipeline_run_log")


def log_dq(rows):
    """rows: list of tuples (stage, entity, check_name, severity, metric, threshold, passed)."""
    if not rows:
        return
    df = spark.createDataFrame(
        [(BATCH_ID, datetime.utcnow(), *r) for r in rows],
        "batch_id string, run_ts timestamp, stage string, entity string, check_name string, "
        "severity string, metric double, threshold double, passed boolean",
    )
    df.write.format("delta").mode("append").saveAsTable("ops.dq_results")


def load_dq_config() -> dict:
    return json.loads(spark.read.text(DQ_CONFIG_PATH, wholetext=True).first()[0])


# ---------------------------------------------------------------------------------------
# Delta helpers
# ---------------------------------------------------------------------------------------
def upsert_delta(df, table: str, keys: list):
    """Create the table on first run, otherwise MERGE on the business key (idempotent)."""
    if not spark.catalog.tableExists(table):
        df.write.format("delta").saveAsTable(table)
        return
    cond = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    (
        DeltaTable.forName(spark, table)
        .alias("t")
        .merge(df.alias("s"), cond)
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )


def replace_partitions(df, table: str, column: str, values: list):
    """Idempotent batch write: atomically replace only the rows whose `column` is in `values`."""
    if not spark.catalog.tableExists(table):
        df.write.format("delta").saveAsTable(table)
        return
    predicate = f"{column} IN (" + ",".join(f"'{v}'" for v in values) + ")"
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", predicate)
        .option("mergeSchema", "true")
        .saveAsTable(table)
    )


def clean_str(col):
    """Trim; turn blank strings into NULL."""
    c = F.trim(F.col(col)) if isinstance(col, str) else F.trim(col)
    return F.when(F.length(c) == 0, F.lit(None)).otherwise(c)


ensure_schemas()
print(f"Config loaded. batch_id={BATCH_ID}")

# %% [markdown]
# ### Ops tables created on first use
# | table | purpose |
# |---|---|
# | `ops.watermarks` | last processed partition / timestamp per stage & entity |
# | `ops.pipeline_run_log` | row counts and status per stage per run |
# | `ops.dq_results` | every data-quality check outcome (feeds the monitoring report) |
