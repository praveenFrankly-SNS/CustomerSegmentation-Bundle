# Databricks notebook source
# MAGIC %md
# MAGIC # JDBC Ingestion Pipeline (Bronze Layer)
# MAGIC **Responsibility**: Connects to the PostgreSQL operational database and loads raw tables into the Bronze Delta layer.
# MAGIC 
# MAGIC This notebook is an orchestration entry point. It resolves inputs via standard widgets,
# MAGIC loads configurations, reads PostgreSQL tables in parallel, and logs results.
# MAGIC %pip install pyyaml
# COMMAND ----------
import sys
import time
from pathlib import Path
from pyspark.sql import SparkSession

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
from src.shared.logger import get_logger
from src.shared.validation import validate_dataframe_not_empty
from src.ingestion.database import read_jdbc_table
# COMMAND ----------
# Initialize Spark Session
spark = SparkSession.builder.getOrCreate()
# COMMAND ----------
# MAGIC %md
# MAGIC ### Configuration & Input Parameters
# COMMAND ----------
dbutils.widgets.text("catalog", "retail_dev", "Catalog Name")
dbutils.widgets.text("schema", "bronze", "Bronze Schema")
dbutils.widgets.text("environment", "dev", "Environment (dev/staging/prod)")
dbutils.widgets.text("secret_scope", "supabase-creds", "Secret Scope")
dbutils.widgets.text("num_partitions", "4", "Parallel Read Partitions")

# Resolve Unified Config and Logger
config = get_config(dbutils)
logger = get_logger("jdbc_ingest")

logger.info("JDBC Ingestion started", catalog=config.catalog, env=config.environment)
# COMMAND ----------
# MAGIC %md
# MAGIC ### Execute Ingestion
# MAGIC Sequentially reads each configured table from PostgreSQL and saves it as an overwrite Delta table in the Bronze layer.
# COMMAND ----------
failed_tables = []

for entry in config.tables:
    src_table = entry["source"]
    tgt_table = entry["target"]
    full_target = f"{config.catalog}.{config.bronze_schema}.{tgt_table}"
    
    logger.info("Ingesting table", source=src_table, target=full_target)
    t0 = time.time()
    
    try:
        # 1. Read table from database in parallel
        df = read_jdbc_table(
            spark=spark,
            secret_scope=config.secret_scope,
            source_table=src_table,
            num_partitions=config.num_partitions,
            dbutils=dbutils
        )
        
        # 2. Basic pre-write validation
        validate_dataframe_not_empty(df, src_table)
        
        # 3. Overwrite destination Delta table (with schema overwrite)
        df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(full_target)
        row_count = spark.table(full_target).count()
        duration = time.time() - t0
        
        # 4. Log successful execution
        logger.log_execution(spark, config.catalog, "bronze_ingestion", full_target, "SUCCESS", row_count, duration)
        logger.success("Ingestion successful", target=full_target, rows=row_count, duration_s=round(duration, 2))
        
    except Exception as e:
        duration = time.time() - t0
        logger.log_execution(spark, config.catalog, "bronze_ingestion", full_target, "FAILED", 0, duration, str(e))
        logger.error("Ingestion failed", source=src_table, error=str(e))
        failed_tables.append(src_table)
# COMMAND ----------
# MAGIC %md
# MAGIC ### Completion Summary
# COMMAND ----------
if failed_tables:
    error_msg = f"JDBC Ingestion failed for tables: {failed_tables}"
    logger.error(error_msg)
    raise RuntimeError(error_msg)
else:
    logger.success("JDBC Ingestion Pipeline completed successfully for all tables!")
