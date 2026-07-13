from pyspark.sql import DataFrame
from pyspark.ml import PipelineModel
from src.ml.feature_selection import select_features
from src.ml.preprocessing import preprocess_data
from src.ml.pipeline import build_pipeline

def run_training_pipeline(features_df: DataFrame, config: dict, model_save_path: str) -> PipelineModel:
    """
    Orchestrates the training pipeline: feature selection, preprocessing, pipeline fitting, and persistence.
    """
    features = config.get("features", [])
    
    # 1. Feature selection
    selected_df = select_features(features_df, features)
    
    # 2. Preprocessing (missing values and outlier capping)
    preprocessed_df = preprocess_data(selected_df, features)
    
    # 3. Build Spark ML Pipeline
    pipeline = build_pipeline(config)
    
    # 4. Train/Fit PipelineModel
    model = pipeline.fit(preprocessed_df)
    
    # 5. Persist Model using native Spark ML persistence
    model.write().overwrite().save(model_save_path)
    
    return model
