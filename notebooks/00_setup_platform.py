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

# %%
import sys
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField, StringType, LongType,
    DoubleType, DateType, TimestampType
)

# %%
# Add project root to sys.path to allow imports when run in Databricks context
sys.path.insert(0, str(Path(globals().get("notebook_info", "")).resolve().parents[1]))
try:
    # Resolve sys.path in local and standard runs
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
except NameError:
    pass

from src.shared.config import get_config
from src.shared.constants import BRONZE, OPERATIONS, EXECUTION_LOG

# %%
# Initialize Spark Session
spark = SparkSession.builder.getOrCreate()

# %%
# MAGIC %md
# MAGIC ### Configuration Widgets
# MAGIC We configure widgets to make the catalog and environment names dynamic in the Databricks UI.

# %%
dbutils.widgets.text("catalog", "retail_dev", "Catalog Name")
dbutils.widgets.text("environment", "dev", "Environment (dev/staging/prod)")

# Retrieve parameters using unified config layer
config = get_config(dbutils)

print(f"Configuring workspace environment:")
print(f"  - Environment: {config.environment}")
print(f"  - Catalog: {config.catalog}")
print(f"  - Bronze Schema: {config.catalog}.{BRONZE}")
print(f"  - Operations Schema: {config.catalog}.{OPERATIONS}")

# %%
# MAGIC %md
# MAGIC ### 1. Create Unity Catalog Database & Schemas

# %%
# Create Catalog
spark.sql(f"CREATE CATALOG IF NOT EXISTS {config.catalog}")
print(f"✓ Catalog '{config.catalog}' ready.")

# Create Bronze Schema
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {config.catalog}.{BRONZE}")
print(f"✓ Bronze schema '{config.catalog}.{BRONZE}' ready.")

# Create Operations Schema
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {config.catalog}.{OPERATIONS}")
print(f"✓ Operations schema '{config.catalog}.{OPERATIONS}' ready.")

# %%
# MAGIC %md
# MAGIC ### 2. Initialize Operational Logs
# MAGIC We create the `pipeline_execution_log` table with its exact schema if it doesn't already exist.

# %%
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

# %%
print("Workspace setup complete!")
