# =====================================================================
# Customer Segmentation — Shared: Unified Logger
# =====================================================================
# Provides JSON-formatted stdout logging and standardized execution logging 
# to the operations Delta metadata tables.
# =====================================================================

import uuid
from datetime import datetime, timezone
from typing import Optional
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField, StringType, LongType,
    DoubleType, DateType, TimestampType
)
from src.shared.logger.pipeline_logger import PipelineLogger
from src.shared.constants import OPERATIONS, EXECUTION_LOG

class AcceleratorLogger:
    """
    Unified logger class wrapping structural JS`ON stdout log prints and
    database execution log table insertions.
    """
    def __init__(self, module_name: str, run_id: Optional[str] = None):
        self.run_id = run_id or str(uuid.uuid4())
        self.stdout_logger = PipelineLogger(module=module_name, run_id=self.run_id)

    def info(self, msg: str, **kwargs):
        self.stdout_logger.info(msg, **kwargs)

    def warn(self, msg: str, **kwargs):
        self.stdout_logger.warn(msg, **kwargs)

    def error(self, msg: str, **kwargs):
        self.stdout_logger.error(msg, **kwargs)

    def success(self, msg: str, **kwargs):
        self.stdout_logger.success(msg, **kwargs)

    def log_execution(self, spark: SparkSession, catalog: str, task_name: str, 
                      table_name: str, status: str, rows_processed: int, 
                      duration_seconds: float, message: str = ""):
        """
        Appends a standardized performance auditing record directly to the 
        delta log table operations.pipeline_execution_log. Falls back to 
        stdout logging if table is not yet established.
        """
        log_record = [{
            "log_id":           str(uuid.uuid4()),
            "run_id":           self.run_id,
            "run_date":         datetime.now(timezone.utc).date(),
            "task_name":        task_name,
            "table_name":       table_name,
            "status":           status,
            "rows_processed":   int(rows_processed),
            "duration_seconds": round(duration_seconds, 2),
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
        
        log_table = f"{catalog}.{OPERATIONS}.{EXECUTION_LOG}"
        try:
            df = spark.createDataFrame(log_record, schema=schema)
            df.write.mode("append").saveAsTable(log_table)
            self.info("Delta execution log appended successfully", log_table=log_table, status=status, table=table_name)
        except Exception as err:
            self.stdout_logger.warning(
                self.stdout_logger._format(
                    "WARN", 
                    f"Could not insert execution log to Delta table: {err}. Logging metadata via stdout instead.",
                    status=status,
                    table=table_name,
                    rows_processed=rows_processed,
                    duration_s=round(duration_seconds, 2),
                    message=message
                )
            )


def get_logger(module_name: str, run_id: Optional[str] = None) -> AcceleratorLogger:
    """Helper method to instantiate unified logger."""
    return AcceleratorLogger(module_name, run_id)
