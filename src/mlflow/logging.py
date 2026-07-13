import mlflow
import os
from datetime import datetime, timezone
from src.shared.logger import get_logger

logger = get_logger("mlflow_logging")

def log_pipeline_parameters(config: dict):
    """
    Logs configuration parameters (algorithm parameters, scaling, features list) to MLflow.
    """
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

def log_pipeline_metrics(metrics: dict, run_durations: dict):
    """
    Logs clustering metrics and execution durations to MLflow.
    """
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

def log_dataset_metadata(spark, catalog: str, gold_schema: str, features_df):
    """
    Logs details about the training dataset to MLflow using tags.
    """
    table_name = f"{catalog}.{gold_schema}.customer_features"
    customer_count = features_df.count()
    
    # Attempt to retrieve Delta table version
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

def log_pipeline_artifacts(project_root: str, reports_dir: str):
    """
    Logs config files and reports artifacts to MLflow.
    """
    # Log configs
    config_dir = os.path.join(project_root, "config")
    for f in ["pipeline.yml", "models.yml"]:
        path = os.path.join(config_dir, f)
        if os.path.exists(path):
            mlflow.log_artifact(path, artifact_path="config")
            
    # Log reports
    if os.path.exists(reports_dir):
        for f in os.listdir(reports_dir):
            path = os.path.join(reports_dir, f)
            if os.path.isfile(path):
                mlflow.log_artifact(path, artifact_path="reports")
                
    logger.info("Successfully logged reports and configs as MLflow run artifacts.")
