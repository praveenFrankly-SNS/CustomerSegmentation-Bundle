from pyspark.ml import PipelineModel
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.sql import DataFrame

def compute_evaluation_metrics(predictions_df: DataFrame, model: PipelineModel) -> dict:
    """
    Computes standard clustering metrics: Silhouette score, Davies-Bouldin index, and Inertia.
    """
    metrics = {}
    
    # 1. Compute Silhouette Score
    eval_silhouette = ClusteringEvaluator(
        featuresCol="scaled_features",
        predictionCol="prediction",
        metricName="silhouette"
    )
    try:
        metrics["silhouette_score"] = eval_silhouette.evaluate(predictions_df)
    except Exception as e:
        metrics["silhouette_score"] = float('nan')
        metrics["silhouette_error"] = str(e)
        
    # 2. Compute Davies-Bouldin Index (using scikit-learn for compatibility and safety)
    try:
        from sklearn.metrics import davies_bouldin_score
        import numpy as np
        
        # Sample to 50k rows max to avoid driver OOM for large datasets
        total_rows = predictions_df.count()
        if total_rows > 50000:
            sample_df = predictions_df.sample(withReplacement=False, fraction=50000.0 / total_rows, seed=42)
        else:
            sample_df = predictions_df
            
        pdf = sample_df.select("scaled_features", "prediction").toPandas()
        X = np.array([v.toArray() for v in pdf["scaled_features"]])
        labels = pdf["prediction"].values
        
        metrics["davies_bouldin_index"] = float(davies_bouldin_score(X, labels))
    except Exception as e:
        metrics["davies_bouldin_index"] = float('nan')
        metrics["davies_bouldin_error"] = str(e)
        
    # 3. Retrieve Inertia (Within-Cluster Sum of Squared Errors / WCSS) from KMeans stage
    try:
        kmeans_model = model.stages[-1]
        metrics["inertia"] = kmeans_model.summary.trainingCost
    except Exception as e:
        metrics["inertia"] = float('nan')
        metrics["inertia_error"] = str(e)
        
    return metrics
