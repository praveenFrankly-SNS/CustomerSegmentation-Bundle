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
        
    # 2. Compute Davies-Bouldin Index
    eval_db = ClusteringEvaluator(
        featuresCol="scaled_features",
        predictionCol="prediction",
        metricName="daviesBouldin"
    )
    try:
        metrics["davies_bouldin_index"] = eval_db.evaluate(predictions_df)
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
