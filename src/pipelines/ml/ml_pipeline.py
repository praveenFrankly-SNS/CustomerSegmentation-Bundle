# =====================================================================
# Customer Segmentation — ML Pipeline Orchestrator
# =====================================================================
# Responsibility: Loads Gold features, trains K-Means model, evaluates
# silhouette scores, registers the best model, and writes segment
# assignments to the Gold layer.
#
# Improvements over v1 (04_kmeans_clustering.py):
#   - Model logic extracted to CustomerSegmentationModel class
#   - k_min/k_max/seed/threshold loaded from config/models.yml
#   - Silhouette guardrail: registration skipped if score below threshold
#   - Model registered to Unity Catalog model registry
#   - Structured logging throughout; WARN logged on threshold miss
# =====================================================================

import sys
import uuid
import time
from pathlib import Path
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, concat, lit

sys.path.insert(0, str(Path(__file__).resolve().parents[3]))
from src.shared.utils.config_loader import load_config, add_project_to_path
from src.shared.logger import PipelineLogger
from src.pipelines.ml.segmentation.customer_segmentation import CustomerSegmentationModel

add_project_to_path()


def main():
    spark = SparkSession.builder.getOrCreate()
    cfg   = load_config()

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

    model_cfg = {
        "features": merged_cfg.get("features", []),
        "k_min": merged_cfg.get("model", {}).get("parameters", {}).get("k_min", 3),
        "k_max": merged_cfg.get("model", {}).get("parameters", {}).get("k_max", 7),
        "seed": merged_cfg.get("model", {}).get("parameters", {}).get("seed", 42),
        "min_silhouette_threshold": merged_cfg.get("model", {}).get("min_silhouette_threshold", 0.25),
        "mlflow": merged_cfg.get("mlflow", {})
    }

    catalog = cfg["pipeline"]["catalog"]
    gold    = cfg["pipeline"]["gold_schema"]
    ops     = cfg["pipeline"]["operations_schema"]
    run_id  = str(uuid.uuid4())

    logger = PipelineLogger(module="ml_pipeline", run_id=run_id)
    logger.info("ML Training Pipeline started", catalog=catalog)

    # ── Step 1: Load Gold Feature Matrix ──────────────────────────────
    features_df = spark.table(f"{catalog}.{gold}.customer_features")
    logger.info("Feature matrix loaded", rows=features_df.count())

    # ── Step 2: Train Model ───────────────────────────────────────────
    t0 = time.time()
    seg_model = CustomerSegmentationModel(spark, model_cfg, run_id)
    seg_model.fit(features_df)
    train_duration = time.time() - t0

    summary = seg_model.summary
    logger.info(
        "Hyperparameter study complete",
        best_k=summary["best_k"],
        best_silhouette=summary["best_silhouette"],
        scores=summary["silhouette_scores"],
        duration_s=round(train_duration, 2),
    )

    # ── Step 3: Silhouette Guardrail Check ────────────────────────────
    if not seg_model.silhouette_passes_threshold():
        logger.warn(
            "Best silhouette score is below minimum threshold. "
            "Model will NOT be registered. Review cluster quality.",
            best_silhouette=summary["best_silhouette"],
            threshold=model_cfg.get("min_silhouette_threshold", 0.25),
        )
    else:
        logger.success(
            "Silhouette threshold passed.",
            best_silhouette=summary["best_silhouette"],
        )

    # ── Step 4: Register Model ────────────────────────────────────────
    model_uri = seg_model.register(catalog=catalog)
    if model_uri:
        logger.success("Model registered to Unity Catalog", uri=model_uri)
    else:
        logger.warn("Model registration skipped (threshold or error).")

    # ── Step 5: Write Segment Assignments ────────────────────────────
    logger.info("Generating segment predictions...")
    predictions = seg_model.predict(features_df)

    # Map segment IDs to human-readable labels from config
    label_map = cfg.get("segment_labels", {})
    output_df = predictions.select(
        col("customer_id"),
        col("prediction").alias("segment_id"),
    )

    # Apply configured label mapping if available
    if label_map:
        from pyspark.sql.functions import create_map
        from itertools import chain
        mapping_expr = create_map(
            [lit(x) for x in chain(*[(k, v) for k, v in label_map.items()])]
        )
        output_df = output_df.withColumn(
            "segment_label",
            mapping_expr[col("segment_id").cast("string")]
        ).fillna({"segment_label": "Unknown"})
    else:
        output_df = output_df.withColumn(
            "segment_label", concat(lit("Segment_"), col("segment_id"))
        )

    output_df = output_df.withColumn("pipeline_run_id", lit(run_id))

    output_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
        f"{catalog}.{gold}.customer_segments"
    )
    assigned = output_df.count()
    logger.success("Segment assignments written",
                   rows=assigned, best_k=summary["best_k"])

    logger.success("ML Training Pipeline complete",
                   catalog=catalog, run_id=run_id)


if __name__ == "__main__":
    main()
