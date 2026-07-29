# =====================================================================
# Customer Segmentation — Operations: Model Performance Monitor
# =====================================================================
# Tracks silhouette score history across MLflow training runs.
# Alerts if the latest model's silhouette degrades > 10% from
# the registered model's baseline score.
# =====================================================================

import sys
import uuid
from pathlib import Path
from datetime import datetime, timezone

import mlflow
from pyspark.sql import SparkSession

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from src.shared.utils.config_loader import load_config, add_project_to_path
from src.shared.logger import PipelineLogger

add_project_to_path()

DEGRADATION_THRESHOLD_PCT = 10.0  # alert if silhouette drops >10%


def main():
    spark = SparkSession.builder.getOrCreate()
    cfg     = load_config()

    # Load models config from config/models.yml
    import yaml
    try:
        from src.shared.utils.config_loader import get_project_root
        project_root = get_project_root()
        models_cfg_path = project_root / "config" / "models.yml"
        with open(models_cfg_path) as f:
            models_cfg = yaml.safe_load(f) or {}
    except Exception as ex:
        print(f"[WARN] Failed to load config/models.yml: {ex}")
        models_cfg = {}

    merged_cfg = {**cfg, **models_cfg}

    catalog = merged_cfg["pipeline"]["catalog"]
    run_id  = str(uuid.uuid4())

    model_cfg   = {
        "features": merged_cfg.get("features", []),
        "k_min": merged_cfg.get("model", {}).get("parameters", {}).get("k_min", 3),
        "k_max": merged_cfg.get("model", {}).get("parameters", {}).get("k_max", 7),
        "seed": merged_cfg.get("model", {}).get("parameters", {}).get("seed", 42),
        "min_silhouette_threshold": merged_cfg.get("model", {}).get("min_silhouette_threshold", 0.25),
        "mlflow": merged_cfg.get("mlflow", {})
    }
    mlflow_cfg  = merged_cfg.get("mlflow", {})
    exp_path    = mlflow_cfg.get("experiment_path", "/Shared/Customer_Segmentation_ML")
    model_name  = mlflow_cfg.get("registered_model_name", "customer_segmentation_kmeans")

    logger = PipelineLogger(module="model_monitor", run_id=run_id)
    logger.info("Model Monitor started", catalog=catalog)

    mlflow.set_experiment(exp_path)

    # ── Fetch latest two Final_Segmentation_Model runs ────────────────
    client = mlflow.tracking.MlflowClient()
    experiment = client.get_experiment_by_name(exp_path)
    if experiment is None:
        logger.warn("MLflow experiment not found. Skipping model monitoring.",
                    experiment=exp_path)
        return

    runs = client.search_runs(
        experiment_ids=[experiment.experiment_id],
        filter_string="tags.mlflow.runName = 'Final_Segmentation_Model'",
        order_by=["start_time DESC"],
        max_results=5,
    )

    if len(runs) < 2:
        logger.info("Not enough runs for comparison yet.", runs_found=len(runs))
        return

    latest_score   = runs[0].data.metrics.get("final_silhouette_score", -1)
    previous_score = runs[1].data.metrics.get("final_silhouette_score", -1)

    if previous_score > 0:
        degradation_pct = ((previous_score - latest_score) / previous_score) * 100
    else:
        degradation_pct = 0.0

    if degradation_pct > DEGRADATION_THRESHOLD_PCT:
        logger.warn(
            "Model performance degradation detected!",
            latest_silhouette=round(latest_score, 4),
            previous_silhouette=round(previous_score, 4),
            degradation_pct=round(degradation_pct, 2),
            threshold_pct=DEGRADATION_THRESHOLD_PCT,
        )
    else:
        logger.success(
            "Model performance is stable.",
            latest_silhouette=round(latest_score, 4),
            previous_silhouette=round(previous_score, 4),
            degradation_pct=round(degradation_pct, 2),
        )

    logger.success("Model monitoring complete")


if __name__ == "__main__":
    main()
