import mlflow
import mlflow.spark
try:
    import mlflow.tracking._model_registry.utils
    mlflow.tracking._model_registry.utils._get_registry_uri_from_spark_session = lambda: "databricks-uc"
except Exception:
    pass
from src.shared.logger import get_logger

logger = get_logger("mlflow_registry")

def register_trained_model(model, config: dict, artifact_path: str = "model"):
    """
    Saves the fitted PySpark PipelineModel to MLflow and registers it in the registry.
    Falls back gracefully if the registry is not available or supported.
    """
    model_name = config.get("mlflow", {}).get("registered_model_name", "customer_segmentation_kmeans")
    
    # 1. Log the Spark ML model to the active MLflow run
    try:
        mlflow.spark.log_model(
            spark_model=model,
            artifact_path=artifact_path
        )
        logger.info(f"Successfully logged Spark ML model to MLflow artifact path '{artifact_path}'.")
    except Exception as e:
        logger.error(f"Failed to log Spark ML model to MLflow. Error: {str(e)}")
        # Raise this exception as model logging is critical for the run history
        raise e
        
    # 2. Register the logged model in the Model Registry (Optional fallback)
    try:
        active_run = mlflow.active_run()
        if active_run:
            run_id = active_run.info.run_id
            model_uri = f"runs:/{run_id}/{artifact_path}"
            
            # Register the model
            mlflow.register_model(model_uri=model_uri, name=model_name)
            logger.info(f"Successfully registered model '{model_name}' in the Model Registry.")
        else:
            logger.warn("No active MLflow run found. Model registration skipped.")
    except Exception as e:
        logger.warn(
            f"Failed to register model '{model_name}' in the Model Registry. "
            f"This is expected if your workspace has limited Model Registry support (e.g. Free Edition). "
            f"Error details: {str(e)}"
        )
