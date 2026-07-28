# Databricks notebook source
# MAGIC %pip install pyyaml
# COMMAND ----------

# MAGIC %md
# MAGIC # 🔍 Feature Drift Monitor + Pipeline Monitor — Customer Segmentation
# MAGIC **Part A**: Computes feature drift vs baseline and logs to `operations.feature_drift_log`.
# MAGIC **Part B**: Audits `pipeline_execution_log` for SLA breaches and task failures,
# MAGIC writes a daily summary to `operations.daily_monitoring_summary`.

# COMMAND ----------

import sys
import uuid
from pathlib import Path
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType,
    DateType, TimestampType, LongType, IntegerType
)

# ── Resolve bundle root via Databricks context (no __file__ needed) ──────────
try:
    notebook_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()  # noqa
    project_root = "/Workspace" + notebook_path.split("/notebooks/")[0]
    if project_root not in sys.path:
        sys.path.insert(0, project_root)
except Exception:
    try:
        sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    except NameError:
        pass

# COMMAND ----------

from src.shared.utils.config_loader import load_config
from src.shared.logger.pipeline_logger import PipelineLogger

# COMMAND ----------

# MAGIC %md ## Setup & Configuration

# COMMAND ----------

spark   = SparkSession.builder.getOrCreate()
cfg     = load_config()
catalog = cfg["pipeline"]["catalog"]
gold    = cfg["pipeline"]["gold_schema"]
ops     = cfg["pipeline"]["operations_schema"]
run_id  = str(uuid.uuid4())
today   = datetime.now(timezone.utc).date()

print(f"Catalog : {catalog}")
print(f"Run ID  : {run_id}")
print(f"Date    : {today}")

# COMMAND ----------

# MAGIC %md ## Part A — Feature Drift Monitoring

# COMMAND ----------

MONITORED_FEATURES = [
    "total_orders", "total_spend", "avg_order_value",
    "recency_days", "promo_use_ratio", "loyalty_points",
]
DRIFT_ALERT_THRESHOLD_PCT = 20.0  # alert if mean shifts >20%

logger_drift = PipelineLogger(module="feature_monitor", run_id=run_id)
logger_drift.info("Feature Drift Monitor started", catalog=catalog)

# COMMAND ----------

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {catalog}.{ops}.feature_drift_log
    (drift_id STRING, run_id STRING, run_date DATE, feature_name STRING,
     current_mean DOUBLE, baseline_mean DOUBLE, drift_pct DOUBLE,
     alert_triggered STRING, created_at TIMESTAMP)
    USING DELTA
""")

current_df = spark.table(f"{catalog}.{gold}.customer_features")
drift_log  = spark.table(f"{catalog}.{ops}.feature_drift_log")
has_baseline = drift_log.count() > 0

drift_rows = []
for feature in MONITORED_FEATURES:
    current_mean_row = current_df.agg(F.avg(feature).alias("mean")).collect()[0]
    current_mean = float(current_mean_row["mean"] or 0.0)

    if has_baseline:
        baseline_row = (
            drift_log
            .filter(F.col("feature_name") == feature)
            .orderBy(F.col("run_date").desc())
            .limit(1)
            .select("current_mean")
            .collect()
        )
        baseline_mean = float(baseline_row[0]["current_mean"]) if baseline_row else current_mean
    else:
        baseline_mean = current_mean  # first run — no drift possible

    drift_pct = abs((current_mean - baseline_mean) / baseline_mean) * 100 if baseline_mean != 0 else 0.0
    alert = "YES" if drift_pct > DRIFT_ALERT_THRESHOLD_PCT else "NO"

    if alert == "YES":
        logger_drift.warn("Feature drift alert", feature=feature,
                          current_mean=round(current_mean, 4),
                          baseline_mean=round(baseline_mean, 4),
                          drift_pct=round(drift_pct, 2))

    drift_rows.append({
        "drift_id":        str(uuid.uuid4()),
        "run_id":          run_id,
        "run_date":        today,
        "feature_name":    feature,
        "current_mean":    current_mean,
        "baseline_mean":   baseline_mean,
        "drift_pct":       round(drift_pct, 4),
        "alert_triggered": alert,
        "created_at":      datetime.now(timezone.utc),
    })

drift_schema = StructType([
    StructField("drift_id",        StringType(), False),
    StructField("run_id",          StringType(), False),
    StructField("run_date",        DateType(),   True),
    StructField("feature_name",    StringType(), True),
    StructField("current_mean",    DoubleType(), True),
    StructField("baseline_mean",   DoubleType(), True),
    StructField("drift_pct",       DoubleType(), True),
    StructField("alert_triggered", StringType(), True),
    StructField("created_at",      TimestampType(), True),
])

spark.createDataFrame(drift_rows, schema=drift_schema).write.mode("append").saveAsTable(
    f"{catalog}.{ops}.feature_drift_log"
)

drift_alerts = sum(1 for r in drift_rows if r["alert_triggered"] == "YES")
logger_drift.success("Feature drift monitoring complete",
                     features_checked=len(MONITORED_FEATURES), alerts=drift_alerts)
print(f"✓ Feature drift checked: {len(MONITORED_FEATURES)} features, {drift_alerts} alerts")
display(spark.createDataFrame(drift_rows, schema=drift_schema))

# COMMAND ----------

# MAGIC %md ## Part B — Pipeline Execution Monitor

# COMMAND ----------

SUMMARY_SCHEMA = StructType([
    StructField("summary_id",           StringType(),  False),
    StructField("report_date",          DateType(),    True),
    StructField("total_tasks_run",      LongType(),    True),
    StructField("successful_tasks",     LongType(),    True),
    StructField("failed_tasks",         LongType(),    True),
    StructField("warn_tasks",           LongType(),    True),
    StructField("avg_duration_seconds", DoubleType(),  True),
    StructField("max_duration_seconds", DoubleType(),  True),
    StructField("total_rows_processed", LongType(),    True),
    StructField("sla_breaches",         IntegerType(), True),
    StructField("created_at",           TimestampType(), True),
])

SLA_THRESHOLD_SECONDS = 3600  # 1 hour per task

logger_mon = PipelineLogger(module="pipeline_monitor", run_id=run_id)
logger_mon.info("Pipeline Monitor started", catalog=catalog, date=str(today))

# COMMAND ----------

exec_log  = spark.table(f"{catalog}.{ops}.pipeline_execution_log")
today_log = exec_log.filter(F.col("run_date") == F.lit(today))

stats = today_log.agg(
    F.count("log_id").alias("total_tasks"),
    F.sum(F.when(F.col("status") == "SUCCESS", 1).otherwise(0)).alias("success"),
    F.sum(F.when(F.col("status") == "FAILED",  1).otherwise(0)).alias("failed"),
    F.sum(F.when(F.col("status") == "WARN",    1).otherwise(0)).alias("warn"),
    F.avg("duration_seconds").alias("avg_dur"),
    F.max("duration_seconds").alias("max_dur"),
    F.sum("rows_processed").alias("total_rows"),
).collect()[0]

sla_breaches = today_log.filter(F.col("duration_seconds") > SLA_THRESHOLD_SECONDS).count()

if stats["failed"] and int(stats["failed"]) > 0:
    logger_mon.warn("Failed tasks detected today", failed=int(stats["failed"]))
if sla_breaches > 0:
    logger_mon.warn("SLA breaches detected", count=sla_breaches,
                    threshold_seconds=SLA_THRESHOLD_SECONDS)

summary_row = [{
    "summary_id":           str(uuid.uuid4()),
    "report_date":          today,
    "total_tasks_run":      int(stats["total_tasks"] or 0),
    "successful_tasks":     int(stats["success"]     or 0),
    "failed_tasks":         int(stats["failed"]      or 0),
    "warn_tasks":           int(stats["warn"]        or 0),
    "avg_duration_seconds": float(stats["avg_dur"]   or 0.0),
    "max_duration_seconds": float(stats["max_dur"]   or 0.0),
    "total_rows_processed": int(stats["total_rows"]  or 0),
    "sla_breaches":         int(sla_breaches),
    "created_at":           datetime.now(timezone.utc),
}]

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {catalog}.{ops}.daily_monitoring_summary
    (summary_id STRING, report_date DATE, total_tasks_run LONG, successful_tasks LONG,
     failed_tasks LONG, warn_tasks LONG, avg_duration_seconds DOUBLE,
     max_duration_seconds DOUBLE, total_rows_processed LONG, sla_breaches INT,
     created_at TIMESTAMP)
    USING DELTA
""")

spark.createDataFrame(summary_row, schema=SUMMARY_SCHEMA).write.mode("append").saveAsTable(
    f"{catalog}.{ops}.daily_monitoring_summary"
)

logger_mon.success("Pipeline monitoring complete",
                   total=int(stats["total_tasks"] or 0),
                   failed=int(stats["failed"] or 0),
                   sla_breaches=int(sla_breaches))

print(f"✓ Pipeline monitor summary:")
print(f"  Total tasks   : {int(stats['total_tasks'] or 0)}")
print(f"  Successful    : {int(stats['success'] or 0)}")
print(f"  Failed        : {int(stats['failed'] or 0)}")
print(f"  SLA breaches  : {sla_breaches}")

# COMMAND ----------

print("\n✓ Monitoring Pipeline complete.")
