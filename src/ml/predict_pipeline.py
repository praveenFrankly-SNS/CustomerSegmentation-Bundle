# =====================================================================
# Customer Segmentation — ML: Scikit-Learn Predict Pipeline Orchestrator
# =====================================================================
# Orchestrates local Pandas/Scikit-Learn model prediction on serverless.
# =====================================================================

from typing import Union
from pyspark.sql import DataFrame
from pyspark.sql.types import IntegerType
from src.ml.feature_selection import select_features
from src.ml.preprocessing import preprocess_data
from sklearn.pipeline import Pipeline

def run_prediction_pipeline(features_df: DataFrame, config: dict, model) -> DataFrame:
    """
    Orchestrates the prediction pipeline: uses a fitted Pipeline (in-memory or loaded), 
    preprocesses input features, and generates cluster assignments.
    """
    features = config.get("features", [])
    
    # 1. Feature selection
    selected_df = select_features(features_df, features)
    
    # 2. Preprocessing (missing values and outlier capping)
    preprocessed_df = preprocess_data(selected_df, features)
    
    # Convert Spark DataFrame to Pandas for serverless compatible local driver prediction
    pdf = preprocessed_df.toPandas()
    features_only = pdf[features]
    
    if isinstance(model, str):
        import mlflow.sklearn
        fitted_model = mlflow.sklearn.load_model(model)
    else:
        fitted_model = model
        
    # Generate cluster predictions
    predictions = fitted_model.predict(features_only)
    pdf["prediction"] = predictions.astype(int)
    
    # Return as Spark DataFrame with correct schema mapping
    schema = preprocessed_df.schema.add("prediction", IntegerType(), True)
    return features_df.sparkSession.createDataFrame(pdf, schema=schema)
