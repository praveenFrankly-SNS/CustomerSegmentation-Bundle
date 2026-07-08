# =====================================================================
# Customer Segmentation — ML: CustomerSegmentationModel Class
# =====================================================================
# Encapsulates K-Means fit, evaluate, predict, and register logic.
# Can be imported by other accelerators (CLV, Churn, Recommendations).
# =====================================================================

from typing import Dict, Optional, Tuple

import mlflow
import mlflow.spark
from pyspark.ml.clustering import KMeans, KMeansModel
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.sql import DataFrame, SparkSession


class CustomerSegmentationModel:
    """
    Encapsulates the full K-Means segmentation workflow:
    - Feature assembly and standardisation
    - Hyperparameter search (k_min to k_max) with silhouette evaluation
    - Final model training and MLflow registration
    - Batch prediction on new feature data

    Usage:
        model = CustomerSegmentationModel(spark, cfg)
        model.fit(features_df)
        predictions_df = model.predict(features_df)
        model.register(catalog="cs_prod")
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
        self._scaler_model = None
        self._final_model: Optional[KMeansModel] = None
        self._scaled_df: Optional[DataFrame] = None
        self._mlflow_run_id: Optional[str] = None

    # ── Internal helpers ──────────────────────────────────────────────

    def _assemble_and_scale(self, df: DataFrame) -> DataFrame:
        """Assembles feature vector and applies StandardScaler."""
        assembler = VectorAssembler(
            inputCols=self.feature_cols,
            outputCol="features_raw",
            handleInvalid="skip",
        )
        assembled = assembler.transform(df)
        if self._scaler_model is None:
            scaler = StandardScaler(
                inputCol="features_raw", outputCol="features",
                withStd=True, withMean=True,
            )
            self._scaler_model = scaler.fit(assembled)
        return self._scaler_model.transform(assembled)

    # ── Public API ────────────────────────────────────────────────────

    def fit(self, features_df: DataFrame) -> "CustomerSegmentationModel":
        """
        Runs silhouette-based hyperparameter search over k_min..k_max,
        trains the final model on best_k, and logs all runs to MLflow.
        """
        mlflow.set_experiment(self.experiment_path)
        self._scaled_df = self._assemble_and_scale(features_df)
        evaluator = ClusteringEvaluator(
            predictionCol="prediction",
            featuresCol="features",
            metricName="silhouette",
            distanceMeasure="squaredEuclidean",
        )

        with mlflow.start_run(run_name="KMeans_Hyperparameter_Study") as parent:
            mlflow.set_tag("pipeline_run_id", self.run_id)
            for k in range(self.k_min, self.k_max + 1):
                with mlflow.start_run(run_name=f"KMeans_k_{k}", nested=True):
                    km = KMeans(
                        featuresCol="features", predictionCol="prediction",
                        k=k, seed=self.seed,
                    )
                    m = km.fit(self._scaled_df)
                    preds = m.transform(self._scaled_df)
                    score = evaluator.evaluate(preds)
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

        # Train final model on best_k
        with mlflow.start_run(run_name="Final_Segmentation_Model") as run:
            self._mlflow_run_id = run.info.run_id
            mlflow.set_tag("pipeline_run_id", self.run_id)
            mlflow.set_tag("feature_count", str(len(self.feature_cols)))

            km_final = KMeans(
                featuresCol="features", predictionCol="prediction",
                k=self.best_k, seed=self.seed,
            )
            self._final_model = km_final.fit(self._scaled_df)

            mlflow.log_param("final_k", self.best_k)
            mlflow.log_metric("final_silhouette_score", self.best_silhouette)
            mlflow.spark.log_model(self._final_model, "kmeans_model")

        return self

    def predict(self, features_df: DataFrame) -> DataFrame:
        """Scales input features and returns cluster predictions."""
        if self._final_model is None:
            raise RuntimeError("Model not trained. Call fit() first.")
        scaled = self._assemble_and_scale(features_df)
        return self._final_model.transform(scaled)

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
