# Databricks notebook source
# MAGIC %md
# MAGIC # Unsupervised K-Means Clustering Model
# MAGIC **Responsibility**: Scales numeric customer features, evaluates elbow thresholds, trains a K-Means model, and logs runs to MLflow.

# %%
import mlflow
import mlflow.spark
try:
    import mlflow.tracking._model_registry.utils
    mlflow.tracking._model_registry.utils._get_registry_uri_from_spark_session = lambda: "databricks-uc"
except Exception:
    pass
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, concat, lit
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator

# Initialize Spark session
spark = SparkSession.builder.getOrCreate()

target_catalog = "retail_dev"

# %%
# MAGIC %md
# MAGIC ### 1. Load Feature Matrix
# MAGIC Fetch the conformed customer features matrix compiled in the Gold layer.

# %%
features_df = spark.table(f"{target_catalog}.gold.customer_features")
print(f"Loaded {features_df.count():,} customer profiles for modeling.")

# %%
# MAGIC %md
# MAGIC ### 2. Assemble and Standardize Features
# MAGIC K-Means uses Euclidean distance, making feature scaling critical to prevent high-magnitude metrics (like spend) from dominating.

# %%
# Numeric features used in clustering
input_cols = [
    "tenure_days",
    "total_orders",
    "total_spend",
    "avg_order_value",
    "recency_days",
    "promo_use_ratio",
    "loyalty_points",
    "loyalty_tier_code"
]

print("Assembling vector columns...")
assembler = VectorAssembler(inputCols=input_cols, outputCol="features_raw")
assembled_df = assembler.transform(features_df)

print("Scaling vector features (StandardScaler)...")
scaler = StandardScaler(inputCol="features_raw", outputCol="features", withStd=True, withMean=True)
scaler_model = scaler.fit(assembled_df)
scaled_df = scaler_model.transform(assembled_df)

# %%
# MAGIC %md
# MAGIC ### 3. Optimal Cluster Count (K) Evaluation & MLflow Logging
# MAGIC We loop through potential cluster counts (K = 3 to 6) and select the optimal K using the Silhouette Evaluator.

# %%
evaluator = ClusteringEvaluator(predictionCol="prediction", featuresCol="features", metricName="silhouette", distanceMeasure="squaredEuclidean")

best_k = 5
best_silhouette = -1.0
silhouette_scores = {}

# Start an MLflow parent run for the optimization study
mlflow.set_experiment("/Shared/Customer_Segmentation_ML")

with mlflow.start_run(run_name="KMeans_Hyperparameter_Study") as parent_run:
    for k in range(3, 7):
        with mlflow.start_run(run_name=f"KMeans_k_{k}", nested=True):
            kmeans = KMeans(featuresCol="features", predictionCol="prediction", k=k, seed=42)
            model = kmeans.fit(scaled_df)
            predictions = model.transform(scaled_df)
            
            # Evaluate Silhouette Score
            silhouette = evaluator.evaluate(predictions)
            silhouette_scores[k] = silhouette
            
            print(f"Cluster Size K = {k} | Silhouette Score: {silhouette:.4f}")
            
            # Log params & metrics in MLflow
            mlflow.log_param("k", k)
            mlflow.log_param("seed", 42)
            mlflow.log_metric("silhouette_score", silhouette)
            
            # Track the best K
            if silhouette > best_silhouette:
                best_silhouette = silhouette
                best_k = k

    print(f"Optimal Cluster Count selected: K = {best_k} (Silhouette Score: {best_silhouette:.4f})")
    mlflow.log_param("optimal_k", best_k)
    mlflow.log_metric("best_silhouette_score", best_silhouette)

# %%
# MAGIC %md
# MAGIC ### 4. Train Final Model and Register in MLflow
# MAGIC Train the final K-Means model on the optimal cluster count and save the artifacts.

# %%
print(f"Training final K-Means model with K = {best_k}...")
with mlflow.start_run(run_name="Final_Customer_Segmentation_Model") as run:
    kmeans = KMeans(featuresCol="features", predictionCol="prediction", k=best_k, seed=42)
    final_model = kmeans.fit(scaled_df)
    final_predictions = final_model.transform(scaled_df)
    
    # Log model artifacts
    mlflow.log_param("final_k", best_k)
    mlflow.log_metric("final_silhouette_score", best_silhouette)
    mlflow.spark.log_model(final_model, "kmeans_model")
    
    # Register model in MLflow registry (if environment permits)
    try:
        model_uri = f"runs:/{run.info.run_id}/kmeans_model"
        mlflow.register_model(model_uri, "Retail_Customer_Segmentation_KMeans")
    except Exception as reg_err:
        print(f"Warning: Model registry skip/fail: {reg_err}")

# %%
# MAGIC %md
# MAGIC ### 5. Write Segment Assignments (Gold Output Table)
# MAGIC Join segment IDs back with original customer profiles and write to Unity Catalog.

# %%
# Mapped segment labels
output_df = final_predictions.select(
    col("customer_id"),
    col("prediction").alias("segment_id")
).withColumn("segment_label", concat(lit("Segment_"), col("segment_id")))

# Save segment mappings
output_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable(f"{target_catalog}.gold.customer_segments")

print(f"Segmentation mapping saved: {output_df.count():,} customers assigned.")
# %%
