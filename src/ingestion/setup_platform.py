# =====================================================================
# Customer Segmentation — Platform Setup
# =====================================================================
# Responsibility: Creates all Unity Catalog schemas and operational
# logging tables required before any pipeline runs.
# Run this ONCE as the first task in any environment.
# =====================================================================

import sys
import uuid
from pathlib import Path
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField, StringType, LongType,
    IntegerType, DoubleType, DateType, TimestampType
)

# ── Bootstrap project path ────────────────────────────────────────────
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from src.shared.utils.config_loader import load_config, add_project_to_path
from src.shared.logger.pipeline_logger import PipelineLogger

add_project_to_path()


# ── Schema Definitions for Operational Tables ─────────────────────────

PIPELINE_EXECUTION_LOG_SCHEMA = StructType([
    StructField("log_id",             StringType(),    False),
    StructField("run_id",             StringType(),    False),
    StructField("run_date",           DateType(),      True),
    StructField("task_name",          StringType(),    True),
    StructField("table_name",         StringType(),    True),
    StructField("status",             StringType(),    True),   # SUCCESS | WARN | FAILED
    StructField("rows_processed",     LongType(),      True),
    StructField("duration_seconds",   DoubleType(),    True),
    StructField("message",            StringType(),    True),
    StructField("created_at",         TimestampType(), True),
])

REJECTED_RECORDS_SCHEMA = StructType([
    StructField("rejection_id",       StringType(),    False),
    StructField("run_id",             StringType(),    False),
    StructField("run_date",           DateType(),      True),
    StructField("source_table",       StringType(),    True),
    StructField("rule_name",          StringType(),    True),
    StructField("violation_reason",   StringType(),    True),
    StructField("record_key",         StringType(),    True),   # stringified PK
    StructField("created_at",         TimestampType(), True),
])

FEATURE_METRICS_SCHEMA = StructType([
    StructField("metric_id",          StringType(),    False),
    StructField("run_id",             StringType(),    False),
    StructField("run_date",           DateType(),      True),
    StructField("feature_module",     StringType(),    True),
    StructField("customer_count",     LongType(),      True),
    StructField("feature_count",      IntegerType(),   True),
    StructField("duration_seconds",   DoubleType(),    True),
    StructField("status",             StringType(),    True),
    StructField("created_at",         TimestampType(), True),
])

FEATURE_DRIFT_LOG_SCHEMA = StructType([
    StructField("drift_id",           StringType(),    False),
    StructField("run_id",             StringType(),    False),
    StructField("run_date",           DateType(),      True),
    StructField("feature_name",       StringType(),    True),
    StructField("current_mean",       DoubleType(),    True),
    StructField("baseline_mean",      DoubleType(),    True),
    StructField("drift_pct",          DoubleType(),    True),
    StructField("alert_triggered",    StringType(),    True),   # YES | NO
    StructField("created_at",         TimestampType(), True),
])


def main():
    spark = SparkSession.builder.getOrCreate()
    cfg = load_config()
    catalog = cfg["pipeline"]["catalog"]
    ops = cfg["pipeline"]["operations_schema"]
    run_id = str(uuid.uuid4())
    logger = PipelineLogger(module="setup_platform", run_id=run_id)

    logger.info("Starting platform setup", catalog=catalog)

    schemas_to_create = [
        cfg["pipeline"]["bronze_schema"],
        cfg["pipeline"]["silver_schema"],
        cfg["pipeline"]["gold_schema"],
        ops,
    ]

    # ── Step 1: Create UC Schemas ─────────────────────────────────────
    for schema in schemas_to_create:
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")
        logger.info("Schema ready", schema=f"{catalog}.{schema}")

    # ── Step 2: Create Operational Tables ────────────────────────────
    tables = {
        "pipeline_execution_log": PIPELINE_EXECUTION_LOG_SCHEMA,
        "rejected_records":       REJECTED_RECORDS_SCHEMA,
        "feature_metrics":        FEATURE_METRICS_SCHEMA,
        "feature_drift_log":      FEATURE_DRIFT_LOG_SCHEMA,
    }

    for table_name, schema in tables.items():
        full_name = f"{catalog}.{ops}.{table_name}"
        spark.sql(f"""
            CREATE TABLE IF NOT EXISTS {full_name}
            USING DELTA
            TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')
        """)
        logger.success(f"Operational table ready: {full_name}")

    logger.success("Platform setup complete", catalog=catalog)


if __name__ == "__main__":
    main()
