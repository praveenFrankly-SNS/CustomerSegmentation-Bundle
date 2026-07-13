# Databricks notebook source
# MAGIC %pip install pyyaml
# COMMAND ----------
import sys
import os
import uuid
import time
from pathlib import Path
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
        project_root = str(Path(__file__).resolve().parents[1])
    except NameError:
        project_root = "."
        pass

from src.shared.config import get_config
from src.shared.constants import GOLD, OPERATIONS
from src.shared.logger import get_logger
from src.shared.utils.config_loader import load_config

# Import ML Pipeline Modules
from src.ml.train_pipeline import run_training_pipeline
from src.ml.predict_pipeline import run_prediction_pipeline
from src.ml.persistence import save_customer_segments

# Import Evaluation Modules
from src.evaluation.metrics import compute_evaluation_metrics
from src.evaluation.profiling import profile_segments
from src.evaluation.report import generate_evaluation_report
# COMMAND ----------
# Initialize Spark
spark = SparkSession.builder.getOrCreate()
logger = get_logger("customer_segmentation_ml")

# Setup widgets
dbutils.widgets.text("catalog", "cs_dev", "Catalog Name")
dbutils.widgets.text("environment", "dev", "Environment (dev/staging/prod)")

config = get_config(dbutils)
catalog = config.catalog
run_id = str(uuid.uuid4())

logger.info(f"Starting Customer Segmentation ML & Evaluation Pipeline (Run ID: {run_id})")
# COMMAND ----------
# 1. Load Gold Features Matrix
features_table = f"{catalog}.{GOLD}.customer_features"
logger.info(f"Loading Gold customer features from: {features_table}...")
features_df = spark.table(features_table)
logger.info(f"Loaded feature matrix with {features_df.count()} customer records.")

# 2. Resolve Model Configurations
import yaml
pipeline_cfg = load_config()
models_cfg_path = f"{project_root}/config/models.yml"
logger.info(f"Loading model configurations from: {models_cfg_path}")
with open(models_cfg_path) as f:
    models_cfg = yaml.safe_load(f) or {}

# Merge the configurations
merged_cfg = {**pipeline_cfg, **models_cfg}

# Define Model Path in DBFS or UC Volume (resolved from config)
model_path = merged_cfg.get("model", {}).get("save_path", "dbfs:/models/customer_segmentation/kmeans_model")
logger.info(f"Configured model storage path: {model_path}")

# 3. Execute Training Pipeline
logger.info("Executing ML Training Pipeline...")
train_start = time.time()
pipeline_model = run_training_pipeline(
    features_df=features_df,
    config=merged_cfg,
    model_save_path=model_path
)
train_duration = time.time() - train_start
logger.info(f"ML Training Pipeline completed successfully in {train_duration:.2f} seconds.")

# 4. Execute Prediction Pipeline
logger.info("Executing ML Prediction Pipeline...")
predict_start = time.time()
predictions_raw = run_prediction_pipeline(
    features_df=features_df,
    config=merged_cfg,
    model_path=model_path
)
predict_duration = time.time() - predict_start
logger.info(f"ML Prediction Pipeline completed in {predict_duration:.2f} seconds.")

# 5. Execute Profiling, Label Mapping and Save Centroids/Statistics
logger.info("Executing Cluster Profiling and Heuristic Label Mapping...")
profiling_start = time.time()
final_predictions, labels_mapping = profile_segments(
    predictions_df=predictions_raw,
    features_df=features_df,
    catalog=catalog,
    gold_schema=GOLD
)
profiling_duration = time.time() - profiling_start
logger.info(f"Profiling completed in {profiling_duration:.2f} seconds. Assigned labels: {labels_mapping}")

# 6. Save Labeled Segments to Delta (gold.customer_segments)
logger.info("Saving customer segments to Gold Delta storage...")
save_start = time.time()
rows_saved = save_customer_segments(
    df=final_predictions,
    catalog=catalog,
    schema=GOLD,
    model_version="2.0.0"
)
logger.info(f"Saved {rows_saved} rows to {catalog}.{GOLD}.customer_segments.")

# 7. Evaluate Model Metrics
logger.info("Computing evaluation metrics...")
metrics = compute_evaluation_metrics(
    predictions_df=predictions_raw,
    model=pipeline_model
)
logger.info(f"Clustering Metrics calculated: {metrics}")

# 8. Generate Reports (Markdown & HTML)
reports_path = f"{project_root}/reports"
logger.info(f"Generating evaluation reports in: {reports_path}...")

# Fetch statistics and centroids as local Python lists for reports formatting
stats_list = [r.asDict() for r in spark.table(f"{catalog}.{GOLD}.segment_statistics").collect()]
centroids_list = [r.asDict() for r in spark.table(f"{catalog}.{GOLD}.cluster_centroids").collect()]

generate_evaluation_report(
    metrics=metrics,
    stats=stats_list,
    centroids=centroids_list,
    labels=labels_mapping,
    output_dir=reports_path
)
logger.info(f"Evaluation report written successfully to reports/ folder.")

print("Customer Segmentation Pipeline Execution Successful!")
# COMMAND ----------
# Exit with metrics string
exit_str = f"Silhouette: {metrics.get('silhouette_score', 0.0):.4f} | Davies-Bouldin: {metrics.get('davies_bouldin_index', 0.0):.4f}"
dbutils.notebook.exit(exit_str)
