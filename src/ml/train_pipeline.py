# =====================================================================
# Customer Segmentation — ML: Scikit-Learn Train Pipeline Orchestrator
# =====================================================================
# Orchestrates local Pandas/Scikit-Learn model training on serverless.
# =====================================================================

from pyspark.sql import DataFrame
from sklearn.pipeline import Pipeline
from src.ml.feature_selection import select_features
from src.ml.preprocessing import preprocess_data
from src.ml.pipeline import build_pipeline
from src.shared.logger import get_logger

logger = get_logger("ml_training")

def run_training_pipeline(features_df: DataFrame, config: dict, model_save_path: str = None) -> Pipeline:
    """
    Orchestrates the training pipeline: feature selection, preprocessing, pipeline fitting.
    """
    features = config.get("features", [])
    
    # 1. Feature selection
    selected_df = select_features(features_df, features)
    
    # 2. Preprocessing (missing values and outlier capping)
    preprocessed_df = preprocess_data(selected_df, features)
    
    # Convert Spark DataFrame to Pandas for serverless compatible local ML training
    pdf = preprocessed_df.select(features).toPandas()
    
    # 3. Build Scikit-Learn Pipeline
    pipeline = build_pipeline(config)
    
    # 4. Train/Fit PipelineModel
    pipeline.fit(pdf)
    
    logger.info("Fitted Scikit-Learn clustering model pipeline successfully.")
    return pipeline
