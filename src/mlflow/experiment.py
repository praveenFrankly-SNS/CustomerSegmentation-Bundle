import mlflow
from src.shared.logger import get_logger

logger = get_logger("mlflow_experiment")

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
        logger.warn(f"Failed to set MLflow experiment to {experiment_path}. Using default workspace experiment. Error: {str(e)}")
        # Fallback to current active experiment path or default
        active_exp = mlflow.get_experiment_by_name(experiment_path)
        if active_exp:
            experiment_path = active_exp.name
        else:
            experiment_path = "default"
            
    return experiment_path
