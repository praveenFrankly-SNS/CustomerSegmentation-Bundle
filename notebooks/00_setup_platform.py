# Databricks notebook source
# MAGIC %md
# MAGIC # Platform Setup
# MAGIC **Responsibility**: Creates the Unity Catalog database schemas and operational metadata tables required before running any pipelines.
# MAGIC 
# MAGIC Running this notebook sets up:
# MAGIC 1. Target Catalog
# MAGIC 2. Bronze Schema (for raw table ingestion)
# MAGIC 3. Operations Schema (for pipeline execution logging)
# MAGIC 4. Pipeline Execution Log table
# MAGIC %pip install pyyaml
# COMMAND ----------
import sys
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField, StringType, LongType,
    DoubleType, DateType, TimestampType
)
# COMMAND ----------
# Add project root to sys.path to allow imports when run in Databricks context
try:
    notebook_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
    project_root = "/Workspace" + notebook_path.split("/notebooks/")[0]
    if project_root not in sys.path:
        sys.path.insert(0, project_root)
except Exception:
    try:
        sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    except NameError:
        pass

from src.shared.config import get_config
from src.shared.constants import BRONZE, SILVER, GOLD, OPERATIONS, EXECUTION_LOG
# COMMAND ----------
# Initialize Spark Session
spark = SparkSession.builder.getOrCreate()
# COMMAND ----------
# MAGIC %md
# MAGIC ### Configuration Widgets
# MAGIC We configure widgets to make the catalog and environment names dynamic in the Databricks UI.
# COMMAND ----------
dbutils.widgets.text("catalog", "retail_dev", "Catalog Name")
dbutils.widgets.text("environment", "dev", "Environment (dev/staging/prod)")

# Retrieve parameters using unified config layer
config = get_config(dbutils)

print(f"Configuring workspace environment:")
print(f"  - Environment: {config.environment}")
print(f"  - Catalog: {config.catalog}")
print(f"  - Bronze Schema: {config.catalog}.{BRONZE}")
print(f"  - Operations Schema: {config.catalog}.{OPERATIONS}")
# COMMAND ----------
# MAGIC %md
# MAGIC ### 1. Create Unity Catalog Database & Schemas
# COMMAND ----------
# Create Catalog
spark.sql(f"CREATE CATALOG IF NOT EXISTS {config.catalog}")
print(f"✓ Catalog '{config.catalog}' ready.")

# Create Bronze Schema
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {config.catalog}.{BRONZE}")
print(f"✓ Bronze schema '{config.catalog}.{BRONZE}' ready.")

# Create Silver Schema
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {config.catalog}.{SILVER}")
print(f"✓ Silver schema '{config.catalog}.{SILVER}' ready.")

# Create Gold Schema
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {config.catalog}.{GOLD}")
print(f"✓ Gold schema '{config.catalog}.{GOLD}' ready.")

# Create Operations Schema
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {config.catalog}.{OPERATIONS}")
print(f"✓ Operations schema '{config.catalog}.{OPERATIONS}' ready.")
# COMMAND ----------
# MAGIC %md
# MAGIC ### 2. Initialize Operational Logs
# MAGIC We create the `pipeline_execution_log` table with its exact schema if it doesn't already exist.
# COMMAND ----------
# Define schema for the execution log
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

full_log_table_name = f"{config.catalog}.{OPERATIONS}.{EXECUTION_LOG}"

# Initialize empty DataFrame and save as Delta table to enforce schema
print(f"Initializing operational table: {full_log_table_name}...")
(
    spark.createDataFrame([], PIPELINE_EXECUTION_LOG_SCHEMA)
    .write
    .format("delta")
    .mode("ignore")
    .option("delta.enableChangeDataFeed", "true")
    .saveAsTable(full_log_table_name)
)
print(f"✓ Operational table '{full_log_table_name}' ready.")

# Define schema for operations.rejected_records (Quarantine table)
REJECTED_RECORDS_SCHEMA = StructType([
    StructField("rejection_id",     StringType(),    False),
    StructField("run_id",           StringType(),    False),
    StructField("run_date",         DateType(),      True),
    StructField("source_table",     StringType(),    True),
    StructField("rule_name",        StringType(),    True),
    StructField("violation_reason", StringType(),    True),
    StructField("record_key",       StringType(),    True),
    StructField("created_at",       TimestampType(), True),
])

full_rejected_table_name = f"{config.catalog}.{OPERATIONS}.rejected_records"
print(f"Initializing quarantine table: {full_rejected_table_name}...")
(
    spark.createDataFrame([], REJECTED_RECORDS_SCHEMA)
    .write
    .format("delta")
    .mode("ignore")
    .saveAsTable(full_rejected_table_name)
)
print(f"✓ Quarantine table '{full_rejected_table_name}' ready.")

# Define schema for operations.data_quality_report
DATA_QUALITY_REPORT_SCHEMA = StructType([
    StructField("report_id",        StringType(),    False),
    StructField("run_id",           StringType(),    False),
    StructField("run_date",         DateType(),      True),
    StructField("table_name",       StringType(),    True),
    StructField("stage",            StringType(),    True),   # silver | gold
    StructField("execution_time",   TimestampType(), True),
    StructField("status",           StringType(),    True),   # SUCCESS | WARN | FAILED
    StructField("records_read",     LongType(),      True),
    StructField("records_written",  LongType(),      True),
    StructField("duplicates",       LongType(),      True),
    StructField("invalid_records",  LongType(),      True),
    StructField("quality_score",    DoubleType(),    True),
    StructField("error_message",    StringType(),    True),
    StructField("created_at",       TimestampType(), True),
])

full_dq_table_name = f"{config.catalog}.{OPERATIONS}.data_quality_report"
print(f"Initializing data quality report table: {full_dq_table_name}...")
(
    spark.createDataFrame([], DATA_QUALITY_REPORT_SCHEMA)
    .write
    .format("delta")
    .mode("ignore")
    .saveAsTable(full_dq_table_name)
)
print(f"✓ Data Quality Report table '{full_dq_table_name}' ready.")
# COMMAND ----------
print("Workspace setup complete!")
# COMMAND ----------
# COMMAND ----------
try:
    log_table = f"{config.catalog}.{OPERATIONS}.{EXECUTION_LOG}"
    rows = spark.table(log_table).orderBy("created_at", ascending=False).limit(20).collect()
    output_str = "\n".join([str(r.asDict()) for r in rows])
    dbutils.notebook.exit(output_str)
except Exception as e:
    dbutils.notebook.exit("Error fetching logs: " + str(e))

