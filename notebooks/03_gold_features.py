# Databricks notebook source
# MAGIC %pip install pyyaml
# COMMAND ----------
import sys
import uuid
import time
from pathlib import Path
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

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
from src.shared.constants import SILVER, GOLD, OPERATIONS
from src.shared.logger import get_logger

# Import feature modules
from src.feature_engineering.rfm import calculate_rfm_metrics
from src.feature_engineering.spending import calculate_spending_metrics
from src.feature_engineering.promotions import calculate_promotions_metrics
from src.feature_engineering.loyalty import calculate_loyalty_metrics
from src.feature_engineering.products import calculate_product_affinity_metrics, calculate_product_diversity_metrics
from src.feature_engineering.stores import calculate_store_metrics
from src.feature_engineering.engagement import calculate_engagement_metrics
from src.feature_engineering.feature_builder import assemble_customer_features, validate_assembled_features
from src.transformation.quality import log_dq_report
# COMMAND ----------
# Initialize Spark
spark = SparkSession.builder.getOrCreate()
logger = get_logger("gold_features")
# COMMAND ----------
# Setup widgets
dbutils.widgets.text("catalog", "retail_dev", "Catalog Name")
dbutils.widgets.text("environment", "dev", "Environment (dev/staging/prod)")

config = get_config(dbutils)
catalog = config.catalog
run_id = str(uuid.uuid4())

logger.info(f"Starting Gold Feature Engineering pipeline (Run ID: {run_id})")
# COMMAND ----------
# Fetch key reference timestamp (max order date) from Silver orders
try:
    max_order_date = (
        spark.table(f"{catalog}.{SILVER}.orders")
        .select(F.max("order_date")).collect()[0][0]
    )
    if max_order_date is None:
        max_order_date = datetime.now(timezone.utc).date()
except Exception as e:
    logger.warn(f"Could not retrieve max order_date, defaulting to current date. Error: {str(e)}")
    max_order_date = datetime.now(timezone.utc).date()

logger.info(f"Reference Date for metrics: {max_order_date}")
# COMMAND ----------
# Load conformed Silver DataFrames
customers_df = spark.table(f"{catalog}.{SILVER}.customers")
addresses_df = spark.table(f"{catalog}.{SILVER}.customer_addresses")
loyalty_df = spark.table(f"{catalog}.{SILVER}.loyalty_accounts")
categories_df = spark.table(f"{catalog}.{SILVER}.categories")
products_df = spark.table(f"{catalog}.{SILVER}.products")
stores_df = spark.table(f"{catalog}.{SILVER}.stores")
orders_df = spark.table(f"{catalog}.{SILVER}.orders")
order_items_df = spark.table(f"{catalog}.{SILVER}.order_items")
# COMMAND ----------
# Calculate domain features in parallel/sequence
logger.info("Computing domain-specific features...")

rfm_features = calculate_rfm_metrics(orders_df, str(max_order_date))
spending_features = calculate_spending_metrics(orders_df)
promo_features = calculate_promotions_metrics(orders_df)
loyalty_features = calculate_loyalty_metrics(loyalty_df, str(max_order_date))
prod_affinity_features = calculate_product_affinity_metrics(order_items_df, products_df, categories_df, orders_df)
prod_diversity_features = calculate_product_diversity_metrics(order_items_df, products_df, orders_df)
store_features = calculate_store_metrics(orders_df, stores_df)
engagement_features = calculate_engagement_metrics(customers_df, addresses_df, str(max_order_date))
# COMMAND ----------
# Assemble features
logger.info("Assembling customer feature store dataset...")
gold_features = assemble_customer_features(
    rfm_df=rfm_features,
    spending_df=spending_features,
    promo_df=promo_features,
    loyalty_df=loyalty_features,
    prod_df=prod_affinity_features,
    prod_diversity_df=prod_diversity_features,
    store_df=store_features,
    engagement_df=engagement_features,
    run_id=run_id
)
# COMMAND ----------
# Validate features
logger.info("Running schema and value checks on final feature dataset...")
try:
    validate_assembled_features(gold_features)
except RuntimeError as err:
    logger.error(f"Validation failed: {str(err)}")
    log_dq_report(
        spark=spark,
        catalog=catalog,
        ops_schema=OPERATIONS,
        run_id=run_id,
        table_name="customer_features",
        stage="gold",
        records_read=customers_df.count(),
        records_written=0,
        duplicates=0,
        invalid_records=customers_df.count(),
        status="FAILED",
        error_message=str(err)
    )
    raise err
# COMMAND ----------
# Save Gold table
t_start = time.time()
target_table = f"{catalog}.{GOLD}.customer_features"
logger.info(f"Writing Customer Feature Store to {target_table}...")

gold_features.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(target_table)

records_written = gold_features.count()
duration = time.time() - t_start

# Log metrics
log_dq_report(
    spark=spark,
    catalog=catalog,
    ops_schema=OPERATIONS,
    run_id=run_id,
    table_name="customer_features",
    stage="gold",
    records_read=customers_df.count(),
    records_written=records_written,
    duplicates=0,
    invalid_records=0,
    status="SUCCESS"
)

logger.info(f"✓ Gold customer features created successfully ({records_written} rows, time: {round(duration, 2)}s).")
