# Databricks notebook source
# MAGIC %pip install pyyaml
# COMMAND ----------
import sys
import os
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

import mlflow
import mlflow.spark
try:
    import mlflow.tracking._model_registry.utils
    mlflow.tracking._model_registry.utils._get_registry_uri_from_spark_session = lambda: "databricks-uc"
except Exception:
    pass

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
# MAGIC %md
# MAGIC ### Phase 7: MLflow Helpers Defined Locally
# COMMAND ----------
def setup_mlflow_experiment(config: dict) -> str:
    """
    Sets the active MLflow experiment path based on configurations.
    Returns the resolved path.
    """
    experiment_path = config.get("mlflow", {}).get("experiment_path", "/Shared/Customer_Segmentation_ML")
    try:
        mlflow.set_experiment(experiment_path)
        logger.info(f"MLflow active experiment set to: {experiment_path}")
    except Exception as e:
        logger.warn(f"Failed to set MLflow experiment to {experiment_path}. Using default. Error: {str(e)}")
        # Fallback
        active_exp = mlflow.get_experiment_by_name(experiment_path)
        if active_exp:
            experiment_path = active_exp.name
        else:
            experiment_path = "default"
    return experiment_path

def log_pipeline_parameters(config: dict):
    """
    Logs configuration parameters (algorithm parameters, scaling, features list) to MLflow.
    """
    try:
        model_cfg = config.get("model", {})
        params = model_cfg.get("parameters", {})
        mlflow.log_params({
            "algorithm": model_cfg.get("algorithm", "kmeans"),
            "k": params.get("k", 5),
            "random_seed": params.get("seed", 42),
            "scaling_method": config.get("scaling", {}).get("method", "standard"),
            "features_list": ",".join(config.get("features", []))
        })
        logger.info("Successfully logged configuration parameters to MLflow.")
    except Exception as e:
        logger.warn(f"Failed to log parameters to MLflow: {str(e)}")

def log_pipeline_metrics(metrics: dict, run_durations: dict):
    """
    Logs clustering metrics and execution durations to MLflow.
    """
    try:
        # Log evaluation metrics
        mlflow.log_metrics({
            "silhouette_score": metrics.get("silhouette_score", float('nan')),
            "davies_bouldin_index": metrics.get("davies_bouldin_index", float('nan')),
            "inertia": metrics.get("inertia", float('nan'))
        })
        # Log durations & operational counts
        mlflow.log_metrics({
            "duration_training_seconds": run_durations.get("training", 0.0),
            "duration_prediction_seconds": run_durations.get("prediction", 0.0),
            "duration_evaluation_seconds": run_durations.get("evaluation", 0.0),
            "duration_total_seconds": run_durations.get("total", 0.0),
            "cluster_count": float(metrics.get("cluster_count", 0)),
            "customer_count": float(metrics.get("customer_count", 0)),
            "feature_count": float(metrics.get("feature_count", 0))
        })
        logger.info("Successfully logged metrics and durations to MLflow.")
    except Exception as e:
        logger.warn(f"Failed to log metrics to MLflow: {str(e)}")

def log_dataset_metadata(spark, catalog: str, gold_schema: str, features_df):
    """
    Logs details about the training dataset to MLflow using tags.
    """
    try:
        table_name = f"{catalog}.{gold_schema}.customer_features"
        customer_count = features_df.count()
        try:
            history_df = spark.sql(f"DESCRIBE HISTORY {table_name} LIMIT 1")
            version = str(history_df.collect()[0]["version"])
        except Exception:
            version = "unknown"
        metadata = {
            "dataset_name": "customer_features",
            "dataset_source_table": table_name,
            "dataset_version": version,
            "dataset_row_count": str(customer_count),
            "training_timestamp": datetime.now(timezone.utc).isoformat(),
        }
        mlflow.set_tags(metadata)
        logger.info("Successfully logged dataset metadata tags to MLflow.")
    except Exception as e:
        logger.warn(f"Failed to log dataset metadata to MLflow: {str(e)}")

def log_pipeline_artifacts(project_root: str, reports_dir: str):
    """
    Logs config files and reports artifacts to MLflow.
    """
    try:
        config_dir = os.path.join(project_root, "config")
        for f in ["pipeline.yml", "models.yml"]:
            path = os.path.join(config_dir, f)
            if os.path.exists(path):
                mlflow.log_artifact(path, artifact_path="config")
        if os.path.exists(reports_dir):
            for f in os.listdir(reports_dir):
                path = os.path.join(reports_dir, f)
                if os.path.isfile(path):
                    mlflow.log_artifact(path, artifact_path="reports")
        logger.info("Successfully logged reports and configs as MLflow run artifacts.")
    except Exception as e:
        logger.warn(f"Failed to log artifacts to MLflow: {str(e)}")

def register_trained_model(spark, model, config: dict, catalog: str, artifact_path: str = "model"):
    """
    Saves the fitted PySpark PipelineModel to MLflow and registers it in the registry.
    Ensures safe creation of a UC Volume for intermediate serialization in shared/serverless clusters.
    """
    model_name = config.get("mlflow", {}).get("registered_model_name", "customer_segmentation_kmeans")
    
    # 1. Create a UC Volume for temporary SparkML logging to avoid DBFS restrictions in shared/serverless
    dfs_tmpdir = None
    try:
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.operations")
        spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.operations.mlflow_tmp")
        dfs_tmpdir = f"/Volumes/{catalog}/operations/mlflow_tmp"
        logger.info(f"Using UC Volume for MLflow SparkML serialization: {dfs_tmpdir}")
    except Exception as e:
        logger.warn(f"Could not pre-create UC Volume for serialization. Fallback to default. Error: {str(e)}")

    # 2. Log model to MLflow (safe non-blocking execution)
    logged_successfully = False
    try:
        if dfs_tmpdir:
            mlflow.spark.log_model(
                spark_model=model,
                artifact_path=artifact_path,
                dfs_tmpdir=dfs_tmpdir
            )
        else:
            mlflow.spark.log_model(
                spark_model=model,
                artifact_path=artifact_path
            )
        logger.info(f"Successfully logged Spark ML model to MLflow.")
        logged_successfully = True
    except Exception as e:
        logger.warn(f"Failed to log Spark ML model to MLflow. MLflow tracking will continue. Error: {str(e)}")

    # 3. Register model (optional fallback)
    if logged_successfully:
        try:
            active_run = mlflow.active_run()
            if active_run:
                run_id = active_run.info.run_id
                model_uri = f"runs:/{run_id}/{artifact_path}"
                mlflow.register_model(model_uri=model_uri, name=model_name)
                logger.info(f"Successfully registered model '{model_name}' in the Model Registry.")
        except Exception as e:
            logger.warn(f"Failed to register model '{model_name}' in Model Registry. Error: {str(e)}")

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

# Setup active MLflow experiment
setup_mlflow_experiment(merged_cfg)
# COMMAND ----------
# MAGIC %md
# MAGIC ### Execute Pipeline inside MLflow Run
# COMMAND ----------
total_start = time.time()
run_durations = {}

with mlflow.start_run(run_name=f"kmeans_segmentation_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}") as active_run:
    # A. Log static parameters and dataset metadata
    log_pipeline_parameters(merged_cfg)
    log_dataset_metadata(spark, catalog, GOLD, features_df)
    
    # 3. Execute Training Pipeline
    logger.info("Executing ML Training Pipeline...")
    train_start = time.time()
    pipeline_model = run_training_pipeline(
        features_df=features_df,
        config=merged_cfg
    )
    run_durations["training"] = time.time() - train_start
    logger.info(f"ML Training Pipeline completed successfully in {run_durations['training']:.2f} seconds.")

    # B. Log & register the Spark ML pipeline model (optional fallback registry)
    register_trained_model(spark, pipeline_model, merged_cfg, catalog)

    # 4. Execute Prediction Pipeline
    logger.info("Executing ML Prediction Pipeline...")
    predict_start = time.time()
    predictions_raw = run_prediction_pipeline(
        features_df=features_df,
        config=merged_cfg,
        model=pipeline_model
    )
    run_durations["prediction"] = time.time() - predict_start
    logger.info(f"ML Prediction Pipeline completed in {run_durations['prediction']:.2f} seconds.")

    # 5. Execute Profiling, Label Mapping and Save Centroids/Statistics
    logger.info("Executing Cluster Profiling and Heuristic Label Mapping...")
    profiling_start = time.time()
    final_predictions, labels_mapping = profile_segments(
        predictions_df=predictions_raw,
        features_df=features_df,
        catalog=catalog,
        gold_schema=GOLD
    )
    run_durations["profiling"] = time.time() - profiling_start
    logger.info(f"Profiling completed in {run_durations['profiling']:.2f} seconds. Assigned labels: {labels_mapping}")

    # 5.5. Apply Customer Characteristics Layer (Secondary Business Attributes)
    logger.info("Applying Customer Characteristics Layer to generate secondary attributes...")
    from src.business.characteristics import generate_customer_characteristics
    final_predictions_tagged = generate_customer_characteristics(
        predictions_df=final_predictions,
        features_df=features_df
    )

    # 6. Save Labeled Segments to Delta (gold.customer_segments)
    logger.info("Saving customer segments with characteristics to Gold Delta storage...")
    save_start = time.time()
    rows_saved = save_customer_segments(
        df=final_predictions_tagged,
        catalog=catalog,
        schema=GOLD,
        model_version="2.0.0"
    )
    run_durations["save_delta"] = time.time() - save_start
    logger.info(f"Saved {rows_saved} rows to {catalog}.{GOLD}.customer_segments.")

    # 6.5. Generate and Save Business Segment KPIs (Business Output Layer)
    logger.info("Executing Business Output Layer: Generating Segment KPIs...")
    kpi_start = time.time()
    from src.business.kpis import calculate_and_save_segment_kpis
    # Load conformed customer segments and features to perform clean decoupling
    conformed_segments = spark.table(f"{catalog}.{GOLD}.customer_segments")
    conformed_features = spark.table(f"{catalog}.{GOLD}.customer_features")
    profiled_df = conformed_segments.join(conformed_features, "customer_id", "inner")
    
    segment_kpis_df = calculate_and_save_segment_kpis(
        predictions_df=profiled_df,
        catalog=catalog,
        gold_schema=GOLD
    )
    run_durations["business_kpis"] = time.time() - kpi_start
    logger.info(f"Business KPIs generated and saved to {catalog}.{GOLD}.segment_kpis in {run_durations['business_kpis']:.2f} seconds.")

    # 7. Evaluate Model Metrics
    logger.info("Computing evaluation metrics...")
    eval_start = time.time()
    metrics = compute_evaluation_metrics(
        predictions_df=predictions_raw,
        model=pipeline_model
    )
    run_durations["evaluation"] = time.time() - eval_start
    logger.info(f"Clustering Metrics calculated: {metrics}")

    # Set dynamic metric counts for mlflow logging
    metrics["cluster_count"] = merged_cfg.get("model", {}).get("parameters", {}).get("k", 5)
    metrics["customer_count"] = rows_saved
    metrics["feature_count"] = len(merged_cfg.get("features", []))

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

    # C. Log metrics and artifacts
    run_durations["total"] = time.time() - total_start
    log_pipeline_metrics(metrics, run_durations)
    log_pipeline_artifacts(project_root, reports_path)

    print("Customer Segmentation Pipeline Execution Successful!")

# COMMAND ----------
# Exit with metrics string
exit_str = f"Silhouette: {metrics.get('silhouette_score', 0.0):.4f} | Davies-Bouldin: {metrics.get('davies_bouldin_index', 0.0):.4f}"
dbutils.notebook.exit(exit_str)
