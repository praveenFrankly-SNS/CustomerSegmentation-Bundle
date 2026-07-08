# =====================================================================
# Customer Segmentation — JDBC Ingestion Pipeline
# =====================================================================
# Responsibility: Connects to the PostgreSQL source database and loads
# raw tables into the Bronze Delta layer.
#
# Improvements over v1:
#   - Credentials ONLY from dbutils.secrets (no plaintext fallback)
#   - Catalog, schema, and table list loaded from config/pipeline.yml
#   - Parallel JDBC reads via numPartitions
#   - Structured logging to operations.pipeline_execution_log
#   - Per-table try/except with detailed error capture
# =====================================================================

import sys
import uuid
import time
from pathlib import Path
from datetime import datetime, timezone, date

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField, StringType, LongType,
    DoubleType, DateType, TimestampType
)

# ── Bootstrap project path ────────────────────────────────────────────
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from src.shared.utils.config_loader import load_config, add_project_to_path
from src.shared.logger.pipeline_logger import PipelineLogger

add_project_to_path()


def log_execution(spark, catalog: str, ops: str, run_id: str,
                  task: str, table: str, status: str,
                  rows: int, duration: float, message: str = ""):
    """Appends one row to operations.pipeline_execution_log."""
    row = [{
        "log_id":           str(uuid.uuid4()),
        "run_id":           run_id,
        "run_date":         datetime.now(timezone.utc).date(),
        "task_name":        task,
        "table_name":       table,
        "status":           status,
        "rows_processed":   int(rows),
        "duration_seconds": round(duration, 2),
        "message":          message,
        "created_at":       datetime.now(timezone.utc),
    }]
    schema = StructType([
        StructField("log_id",           StringType(),    False),
        StructField("run_id",           StringType(),    False),
        StructField("run_date",         DateType(),      True),
        StructField("task_name",        StringType(),    True),
        StructField("table_name",       StringType(),    True),
        StructField("status",           StringType(),    True),
        StructField("rows_processed",   LongType(),      True),
        StructField("duration_seconds", DoubleType(),    True),
        StructField("message",          StringType(),    True),
        StructField("created_at",       TimestampType(), True),
    ])
    df = spark.createDataFrame(row, schema=schema)
    df.write.mode("append").saveAsTable(f"{catalog}.{ops}.pipeline_execution_log")


def main():
    spark = SparkSession.builder.getOrCreate()
    cfg = load_config()

    catalog       = cfg["pipeline"]["catalog"]
    bronze_schema = cfg["pipeline"]["bronze_schema"]
    ops           = cfg["pipeline"]["operations_schema"]
    secret_scope  = cfg["pipeline"]["secret_scope"]
    num_partitions = cfg.get("ingestion", {}).get("num_partitions", 4)
    tables_cfg    = cfg.get("ingestion", {}).get("tables", [])
    run_id        = str(uuid.uuid4())

    logger = PipelineLogger(module="jdbc_ingest", run_id=run_id)
    logger.info("JDBC Ingestion started", catalog=catalog, tables=len(tables_cfg))

    # ── Resolve credentials from Databricks Secrets only ─────────────
    try:
        db_host = dbutils.secrets.get(scope=secret_scope, key="db-host")   # noqa: F821
        db_port = dbutils.secrets.get(scope=secret_scope, key="db-port")   # noqa: F821
        db_name = dbutils.secrets.get(scope=secret_scope, key="db-name")   # noqa: F821
        db_user = dbutils.secrets.get(scope=secret_scope, key="db-user")   # noqa: F821
        db_pass = dbutils.secrets.get(scope=secret_scope, key="db-password")  # noqa: F821
    except Exception as e:
        logger.error(
            "Failed to retrieve database credentials from secret scope. "
            "Ensure all keys (db-host, db-port, db-name, db-user, db-password) "
            "are present in the scope configured in config/pipeline.yml.",
            secret_scope=secret_scope,
            error=str(e),
        )
        raise RuntimeError(
            f"Credential retrieval failed for scope '{secret_scope}'. "
            "This pipeline does not support plaintext credential fallbacks."
        ) from e

    jdbc_url = f"jdbc:postgresql://{db_host}:{db_port}/{db_name}"
    connection_props = {
        "user":     db_user,
        "password": db_pass,
        "driver":   "org.postgresql.Driver",
    }

    logger.info("Database connection configured", host=db_host, db=db_name)

    # ── Ingest each table ─────────────────────────────────────────────
    failed_tables = []
    for entry in tables_cfg:
        src_table = entry["source"]
        tgt_table = entry["target"]
        full_target = f"{catalog}.{bronze_schema}.{tgt_table}"
        t0 = time.time()

        logger.info("Ingesting table", source=src_table, target=full_target)
        try:
            df = spark.read.jdbc(
                url=jdbc_url,
                table=src_table,
                properties={**connection_props, "numPartitions": str(num_partitions)},
            )
            df.write.format("delta").mode("overwrite").saveAsTable(full_target)
            row_count = spark.table(full_target).count()
            duration = time.time() - t0
            log_execution(spark, catalog, ops, run_id, "bronze_ingestion",
                          full_target, "SUCCESS", row_count, duration)
            logger.success("Table ingested", target=full_target, rows=row_count,
                           duration_s=round(duration, 2))

        except Exception as e:
            duration = time.time() - t0
            log_execution(spark, catalog, ops, run_id, "bronze_ingestion",
                          full_target, "FAILED", 0, duration, str(e))
            logger.error("Table ingestion failed", source=src_table, error=str(e))
            failed_tables.append(src_table)

    if failed_tables:
        raise RuntimeError(
            f"JDBC ingestion failed for {len(failed_tables)} table(s): {failed_tables}. "
            "Check operations.pipeline_execution_log for details."
        )

    logger.success("JDBC Ingestion Pipeline complete", catalog=catalog)


if __name__ == "__main__":
    main()
