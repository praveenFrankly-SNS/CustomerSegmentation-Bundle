# =====================================================================
# Customer Segmentation — ML: CustomerSegmentationModel Class
# =====================================================================
# Encapsulates Scikit-Learn K-Means fit, evaluate, predict, and register logic.
# Designed for compatibility with Databricks Serverless / Spark Connect compute.
# =====================================================================

import time
from typing import Dict, Optional, Tuple

import mlflow
import mlflow.sklearn
try:
    import mlflow.tracking._model_registry.utils
    mlflow.tracking._model_registry.utils._get_registry_uri_from_spark_session = lambda: "databricks-uc"
except Exception:
    pass

from sklearn.cluster import KMeans
from sklearn.preprocessing import StandardScaler
from sklearn.metrics import silhouette_score
from sklearn.pipeline import Pipeline
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import IntegerType


class CustomerSegmentationModel:
    """
    Encapsulates the full Scikit-Learn K-Means segmentation workflow:
    - Standardisation using StandardScaler
    - Hyperparameter search (k_min to k_max) with silhouette evaluation
    - Final model training and MLflow registration using Pipeline
    - Batch prediction on new feature data
    """

    def __init__(self, spark: SparkSession, model_cfg: dict, run_id: str):
        self.spark = spark
        self.cfg = model_cfg
        self.run_id = run_id

        self.k_min: int = model_cfg.get("k_min", 3)
        self.k_max: int = model_cfg.get("k_max", 7)
        self.seed: int = model_cfg.get("seed", 42)
        self.min_silhouette: float = model_cfg.get("min_silhouette_threshold", 0.25)
        self.feature_cols: list = model_cfg.get("features", [])
        self.experiment_path: str = model_cfg.get("mlflow", {}).get(
            "experiment_path", "/Shared/Customer_Segmentation_ML"
        )
        self.registered_model_name: str = model_cfg.get("mlflow", {}).get(
            "registered_model_name", "customer_segmentation_kmeans"
        )

        self.best_k: Optional[int] = None
        self.best_silhouette: float = -1.0
        self.silhouette_scores: Dict[int, float] = {}
        self._pipeline: Optional[Pipeline] = None
        self._mlflow_run_id: Optional[str] = None

    # ── Public API ────────────────────────────────────────────────────

    def fit(self, features_df: DataFrame) -> "CustomerSegmentationModel":
        """
        Runs silhouette-based hyperparameter search over k_min..k_max,
        trains the final model on best_k, and logs all runs to MLflow.
        """
        mlflow.set_experiment(self.experiment_path)
        
        # Convert Spark DataFrame to Pandas for serverless compatible local ML training
        pdf = features_df.select(self.feature_cols).toPandas()
        
        # Handle scaling separately for silhouette search
        scaler = StandardScaler()
        scaled_data = scaler.fit_transform(pdf)

        evaluator_score = -1.0
        
        with mlflow.start_run(run_name="KMeans_Hyperparameter_Study") as parent:
            mlflow.set_tag("pipeline_run_id", self.run_id)
            for k in range(self.k_min, self.k_max + 1):
                with mlflow.start_run(run_name=f"KMeans_k_{k}", nested=True):
                    km = KMeans(n_clusters=k, random_state=self.seed, n_init='auto')
                    labels = km.fit_predict(scaled_data)
                    
                    score = float(silhouette_score(scaled_data, labels))
                    self.silhouette_scores[k] = score

                    mlflow.log_param("k", k)
                    mlflow.log_param("seed", self.seed)
                    mlflow.log_metric("silhouette_score", score)

                    if score > self.best_silhouette:
                        self.best_silhouette = score
                        self.best_k = k

            mlflow.log_param("optimal_k", self.best_k)
            mlflow.log_metric("best_silhouette_score", self.best_silhouette)
            mlflow.log_dict(
                {str(k): v for k, v in self.silhouette_scores.items()},
                "silhouette_scores.json",
            )

        # Train final pipeline (StandardScaler + KMeans) on best_k
        self._pipeline = Pipeline([
            ('scaler', StandardScaler()),
            ('kmeans', KMeans(n_clusters=self.best_k, random_state=self.seed, n_init='auto'))
        ])
        self._pipeline.fit(pdf)

        with mlflow.start_run(run_name="Final_Segmentation_Model") as run:
            self._mlflow_run_id = run.info.run_id
            mlflow.set_tag("pipeline_run_id", self.run_id)
            mlflow.set_tag("feature_count", str(len(self.feature_cols)))

            mlflow.log_param("final_k", self.best_k)
            mlflow.log_metric("final_silhouette_score", self.best_silhouette)
            mlflow.sklearn.log_model(self._pipeline, "kmeans_model")

        return self

    def predict(self, features_df: DataFrame) -> DataFrame:
        """Scales input features and returns cluster predictions."""
        if self._pipeline is None:
            raise RuntimeError("Model not trained. Call fit() first.")
            
        # Convert to Pandas for serverless compatible local driver predictions
        pdf = features_df.toPandas()
        features_only = pdf[self.feature_cols]
        predictions = self._pipeline.predict(features_only)
        pdf["prediction"] = predictions.astype(int)
        
        # Build target Spark schema preserving original schema and types
        schema = features_df.schema.add("prediction", IntegerType(), True)
        return self.spark.createDataFrame(pdf, schema=schema)

    def silhouette_passes_threshold(self) -> bool:
        """Returns True if best silhouette >= configured minimum threshold."""
        return self.best_silhouette >= self.min_silhouette

    def register(self, catalog: str) -> Optional[str]:
        """
        Registers the model to the MLflow Unity Catalog model registry.
        Skips registration if silhouette is below threshold (guardrail).

        Returns:
            Model URI string if registered; None if skipped.
        """
        if not self.silhouette_passes_threshold():
            return None
        if self._mlflow_run_id is None:
            raise RuntimeError("No MLflow run recorded. Call fit() first.")

        model_uri = f"runs:/{self._mlflow_run_id}/kmeans_model"
        uc_model_name = f"{catalog}.models.{self.registered_model_name}"
        try:
            mlflow.register_model(model_uri, uc_model_name)
            return model_uri
        except Exception as e:
            print(f"[WARN] Model registration skipped/failed: {e}")
            return None

    @property
    def summary(self) -> dict:
        return {
            "best_k":           self.best_k,
            "best_silhouette":  round(self.best_silhouette, 4),
            "silhouette_scores": self.silhouette_scores,
            "threshold_passed": self.silhouette_passes_threshold(),
            "mlflow_run_id":    self._mlflow_run_id,
        }
