# =====================================================================
# Customer Segmentation — Operations: Pipeline Monitor
# =====================================================================
# Audits execution_log for SLA breaches, task failures, and freshness.
# Writes a daily summary to operations.daily_monitoring_summary.
# =====================================================================

import sys
import uuid
from pathlib import Path
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, LongType,
    DoubleType, DateType, TimestampType, IntegerType
)

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from src.shared.utils.config_loader import load_config, add_project_to_path
from src.shared.logger.pipeline_logger import PipelineLogger

add_project_to_path()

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


def main():
    spark = SparkSession.builder.getOrCreate()
    cfg     = load_config()
    catalog = cfg["pipeline"]["catalog"]
    ops     = cfg["pipeline"]["operations_schema"]
    run_id  = str(uuid.uuid4())
    today   = datetime.now(timezone.utc).date()

    logger = PipelineLogger(module="pipeline_monitor", run_id=run_id)
    logger.info("Pipeline Monitor started", catalog=catalog, date=str(today))

    exec_log = spark.table(f"{catalog}.{ops}.pipeline_execution_log")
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

    sla_breaches = today_log.filter(
        F.col("duration_seconds") > SLA_THRESHOLD_SECONDS
    ).count()

    if stats["failed"] > 0:
        logger.warn("Failed tasks detected today", failed=int(stats["failed"]))
    if sla_breaches > 0:
        logger.warn("SLA breaches detected", count=sla_breaches,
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

    logger.success("Pipeline monitoring complete",
                   total=int(stats["total_tasks"] or 0),
                   failed=int(stats["failed"] or 0),
                   sla_breaches=int(sla_breaches))


if __name__ == "__main__":
    main()
