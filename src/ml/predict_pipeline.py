from typing import Union
from pyspark.sql import DataFrame
from pyspark.ml import PipelineModel
from src.ml.feature_selection import select_features
from src.ml.preprocessing import preprocess_data

def run_prediction_pipeline(features_df: DataFrame, config: dict, model: Union[PipelineModel, str]) -> DataFrame:
    """
    Orchestrates the prediction pipeline: uses a fitted PipelineModel (in-memory or loaded), 
    preprocesses input features, and generates cluster assignments.
    """
    features = config.get("features", [])
    
    # 1. Feature selection
    selected_df = select_features(features_df, features)
    
    # 2. Preprocessing (missing values and outlier capping)
    preprocessed_df = preprocess_data(selected_df, features)
    
    # 3. Load or use PipelineModel
    if isinstance(model, str):
        fitted_model = PipelineModel.load(model)
    else:
        fitted_model = model
        
    # 4. Generate cluster predictions
    predictions_df = fitted_model.transform(preprocessed_df)
    
    return predictions_df
