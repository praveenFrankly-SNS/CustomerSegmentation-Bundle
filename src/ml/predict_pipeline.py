from pyspark.sql import DataFrame
from pyspark.ml import PipelineModel
from src.ml.feature_selection import select_features
from src.ml.preprocessing import preprocess_data

def run_prediction_pipeline(features_df: DataFrame, config: dict, model_path: str) -> DataFrame:
    """
    Orchestrates the prediction pipeline: loads a saved PipelineModel, 
    preprocesses input features, and generates cluster assignments.
    """
    features = config.get("features", [])
    
    # 1. Feature selection
    selected_df = select_features(features_df, features)
    
    # 2. Preprocessing (missing values and outlier capping)
    preprocessed_df = preprocess_data(selected_df, features)
    
    # 3. Load saved Spark ML PipelineModel
    model = PipelineModel.load(model_path)
    
    # 4. Generate cluster predictions
    predictions_df = model.transform(preprocessed_df)
    
    # 5. Return DataFrame with customer_id, prediction (cluster_id), and features
    return predictions_df
