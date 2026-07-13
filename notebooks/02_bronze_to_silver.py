# Databricks notebook source
# MAGIC %pip install pyyaml
# COMMAND ----------
import sys
import uuid
import time
from pathlib import Path
from datetime import datetime, timezone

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
from src.shared.constants import BRONZE, SILVER, OPERATIONS
from src.shared.logger import get_logger

# Import Transformation modules
from src.transformation.customers import transform_customers, transform_loyalty, transform_addresses, transform_preferences
from src.transformation.orders import transform_orders, transform_order_items, transform_payments, transform_payment_methods
from src.transformation.products import transform_categories, transform_products, transform_stores, transform_brands
from src.transformation.marketing import transform_promotions, transform_campaigns, transform_coupon_redemptions
from src.transformation.quality import run_entity_quality_checks, write_violations_to_quarantine, log_dq_report
from src.transformation.validation import run_cross_table_validation
# COMMAND ----------
# Initialize Spark
spark = SparkSession.builder.getOrCreate()
# We don't have default arguments for get_logger, so pass module name
logger = get_logger("bronze_to_silver")
# COMMAND ----------
# Setup widgets
dbutils.widgets.text("catalog", "retail_dev", "Catalog Name")
dbutils.widgets.text("environment", "dev", "Environment (dev/staging/prod)")
# COMMAND ----------
config = get_config(dbutils)
catalog = config.catalog
run_id = str(uuid.uuid4())

logger.info(f"Starting Silver Data Transformation pipeline (Run ID: {run_id})")
# COMMAND ----------
# Map of raw tables and their transformations
entities = [
    {
        "name": "customers",
        "bronze_name": "customers",
        "transform_fn": transform_customers,
    },
    {
        "name": "customer_addresses",
        "bronze_name": "customer_addresses",
        "transform_fn": transform_addresses,
    },
    {
        "name": "loyalty_accounts",
        "bronze_name": "loyalty_accounts",
        "transform_fn": transform_loyalty,
    },
    {
        "name": "customer_preferences",
        "bronze_name": "customer_preferences",
        "transform_fn": transform_preferences,
    },
    {
        "name": "categories",
        "bronze_name": "categories",
        "transform_fn": transform_categories,
    },
    {
        "name": "products",
        "bronze_name": "products",
        "transform_fn": transform_products,
    },
    {
        "name": "brands",
        "bronze_name": "brands",
        "transform_fn": transform_brands,
    },
    {
        "name": "stores",
        "bronze_name": "stores",
        "transform_fn": transform_stores,
    },
    {
        "name": "orders",
        "bronze_name": "orders",
        "transform_fn": transform_orders,
    },
    {
        "name": "order_items",
        "bronze_name": "order_items",
        "transform_fn": transform_order_items,
    },
    {
        "name": "payments",
        "bronze_name": "payments",
        "transform_fn": transform_payments,
    },
    {
        "name": "payment_methods",
        "bronze_name": "payment_methods",
        "transform_fn": transform_payment_methods,
    },
    {
        "name": "campaigns",
        "bronze_name": "campaigns",
        "transform_fn": transform_campaigns,
    },
    {
        "name": "promotions",
        "bronze_name": "promotions",
        "transform_fn": transform_promotions,
    },
    {
        "name": "coupon_redemptions",
        "bronze_name": "coupon_redemptions",
        "transform_fn": transform_coupon_redemptions,
    }
]

# Dictionary to hold the conformed passed DataFrames for cross-table referential validation
conformed_tables = {}

for ent in entities:
    t_start = time.time()
    tbl_name = ent["name"]
    bronze_tbl = ent["bronze_name"]
    
    logger.info(f"Processing table: {tbl_name}...")
    
    # 1. Read Bronze
    bronze_df = spark.table(f"{catalog}.{BRONZE}.{bronze_tbl}")
    records_read = bronze_df.count()
    
    # 2. Apply Entity Transformations
    transformed_df = ent["transform_fn"](bronze_df)
    
    # 3. Quality Validation & Deduplication
    passed_df, violations, duplicate_count = run_entity_quality_checks(
        df=transformed_df,
        entity_name=tbl_name,
        run_id=run_id,
        spark=spark
    )
    
    # 4. Write Violations to Quarantine (operations.rejected_records)
    invalid_records = len(violations)
    if invalid_records > 0:
        write_violations_to_quarantine(spark, violations, catalog, OPERATIONS)
        logger.warn(f"Quarantined {invalid_records} invalid records for {tbl_name}.")
        
    conformed_tables[tbl_name] = passed_df
    records_written = passed_df.count()
    
    # 5. Save to Silver table
    passed_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{catalog}.{SILVER}.{tbl_name}")
    
    # 6. Log to data quality report
    duration = time.time() - t_start
    log_dq_report(
        spark=spark,
        catalog=catalog,
        ops_schema=OPERATIONS,
        run_id=run_id,
        table_name=tbl_name,
        stage="silver",
        records_read=records_read,
        records_written=records_written,
        duplicates=duplicate_count,
        invalid_records=invalid_records,
        status="SUCCESS"
    )
    logger.info(f"✓ Table '{tbl_name}' saved to Silver ({records_written} rows).")
# COMMAND ----------
# MAGIC %md
# MAGIC ### Cross-Table Referential Validations
# MAGIC We validate foreign keys (e.g. orders refer to existing customers). 
# MAGIC Orphans are removed from Silver and logged to the quarantine table.
# COMMAND ----------
logger.info("Running cross-table referential validations...")
validated_tables = run_cross_table_validation(
    spark=spark,
    tables=conformed_tables,
    catalog=catalog,
    ops_schema=OPERATIONS,
    run_id=run_id
)

# Overwrite child tables that might have been filtered (orders & order_items)
for tbl_name in ["orders", "order_items"]:
    orig_count = conformed_tables[tbl_name].count()
    validated_count = validated_tables[tbl_name].count()
    orphans = orig_count - validated_count
    
    if orphans > 0:
        logger.warn(f"Removed {orphans} orphaned records from Silver {tbl_name} via referential checks.")
        # Re-save the conformed tables after orphan filtering
        validated_tables[tbl_name].write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
            f"{catalog}.{SILVER}.{tbl_name}"
        )
        
        # Log update to execution
        log_dq_report(
            spark=spark,
            catalog=catalog,
            ops_schema=OPERATIONS,
            run_id=run_id,
            table_name=tbl_name,
            stage="silver_referential_cleanup",
            records_read=orig_count,
            records_written=validated_count,
            duplicates=0,
            invalid_records=orphans,
            status="SUCCESS",
            error_message=f"Removed {orphans} orphaned records."
        )

logger.info("Silver Data Processing Pipeline completed successfully!")
