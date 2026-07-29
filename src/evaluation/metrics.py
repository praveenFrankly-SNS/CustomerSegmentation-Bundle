# =====================================================================
# Customer Segmentation — Evaluation: Metrics Utilities
# =====================================================================
# Computes Silhouette, Davies-Bouldin, and Inertia metrics using Scikit-Learn.
# Fully compatible with Databricks Serverless Compute / Spark Connect.
# =====================================================================

from sklearn.metrics import silhouette_score, davies_bouldin_score
from pyspark.sql import DataFrame
import numpy as np

def compute_evaluation_metrics(predictions_df: DataFrame, model) -> dict:
    """
    Computes standard clustering metrics: Silhouette score, Davies-Bouldin index, and Inertia.
    """
    metrics = {}
    
    try:
        # Determine feature columns
        if hasattr(model, 'feature_names_in_'):
            features = list(model.feature_names_in_)
        else:
            # Fallback expected features
            default_features = [
                "tenure_days", "total_orders", "total_spend", "avg_order_value", 
                "recency_days", "promo_use_ratio", "loyalty_points", "loyalty_tier_code"
            ]
            features = [c for c in default_features if c in predictions_df.columns]
            
        pdf = predictions_df.select(features + ["prediction"]).toPandas()
        X = pdf[features].values
        labels = pdf["prediction"].values
        
        # Transform features using pipeline scaler
        if hasattr(model, 'named_steps') and 'scaler' in model.named_steps:
            X_scaled = model.named_steps['scaler'].transform(pdf[features])
        else:
            from sklearn.preprocessing import StandardScaler
            X_scaled = StandardScaler().fit_transform(X)
            
        # 1. Compute Silhouette Score
        metrics["silhouette_score"] = float(silhouette_score(X_scaled, labels))
    except Exception as e:
        metrics["silhouette_score"] = float('nan')
        metrics["silhouette_error"] = str(e)
        
    # 2. Compute Davies-Bouldin Index
    try:
        metrics["davies_bouldin_index"] = float(davies_bouldin_score(X_scaled, labels))
    except Exception as e:
        metrics["davies_bouldin_index"] = float('nan')
        metrics["davies_bouldin_error"] = str(e)
        
    # 3. Retrieve Inertia (WCSS) from KMeans stage
    try:
        if hasattr(model, 'named_steps'):
            kmeans_stage = model.named_steps.get('kmeans') or model.named_steps.get('clusterer')
            metrics["inertia"] = float(kmeans_stage.inertia_)
        else:
            metrics["inertia"] = float('nan')
    except Exception as e:
        metrics["inertia"] = float('nan')
        metrics["inertia_error"] = str(e)
        
    return metrics
