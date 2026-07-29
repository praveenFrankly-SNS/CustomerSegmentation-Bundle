# =====================================================================
# Customer Segmentation — ML: Batch Inference & Segment Profiling
# =====================================================================
# Responsibility: Generates centroid profiles, preference summaries,
# and registers unified Gold SQL views for downstream BI consumption.
#
# Improvements over v1 (05_segment_profiling.py):
#   - Config-driven table/view names
#   - Inference timestamp and model run_id added to output tables
#   - Segment labels sourced from config/models.yml
#   - Structured logging throughout
# =====================================================================

import sys
import uuid
from pathlib import Path
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, avg, round as _round, lit

sys.path.insert(0, str(Path(__file__).resolve().parents[4]))
from src.shared.utils.config_loader import load_config, add_project_to_path
from src.shared.logger import PipelineLogger

add_project_to_path()


def main():
    spark = SparkSession.builder.getOrCreate()
    cfg   = load_config()
    catalog = cfg["pipeline"]["catalog"]
    gold    = cfg["pipeline"]["gold_schema"]
    run_id  = str(uuid.uuid4())

    logger = PipelineLogger(module="batch_inference", run_id=run_id)
    logger.info("Batch Inference & Profiling started", catalog=catalog)

    # ── Step 1: Load segments + features ─────────────────────────────
    features = spark.table(f"{catalog}.{gold}.customer_features")
    segments = spark.table(f"{catalog}.{gold}.customer_segments")
    customer_profiles = features.join(segments, "customer_id", "inner")

    # ── Step 2: Register behaviour view ──────────────────────────────
    customer_profiles.createOrReplaceTempView("v_customer_behavior_segments")
    spark.sql(f"""
        CREATE OR REPLACE VIEW {catalog}.{gold}.v_customer_behavior_segments AS
        SELECT f.*, s.segment_id, s.segment_label
        FROM {catalog}.{gold}.customer_features f
        INNER JOIN {catalog}.{gold}.customer_segments s ON f.customer_id = s.customer_id
    """)
    logger.info("Behaviour view registered")

    # ── Step 3: Calculate Segment Centroids ──────────────────────────
    centroids = (
        customer_profiles.groupBy("segment_id", "segment_label")
        .agg(
            count("customer_id").alias("customer_count"),
            _round(avg("total_spend"),        2).alias("avg_total_spend"),
            _round(avg("total_orders"),        2).alias("avg_total_orders"),
            _round(avg("avg_order_value"),     2).alias("avg_order_value"),
            _round(avg("recency_days"),        1).alias("avg_recency_days"),
            _round(avg("promo_use_ratio") * 100, 1).alias("promo_usage_pct"),
            _round(avg("loyalty_points"),      0).cast("int").alias("avg_loyalty_points"),
            _round(avg("tenure_days"),         0).cast("int").alias("avg_customer_tenure_days"),
        )
        .orderBy("segment_id")
        .withColumn("inference_run_id",  lit(run_id))
        .withColumn("inference_time", lit(datetime.now(timezone.utc).isoformat()))
    )

    centroids.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
        f"{catalog}.{gold}.segment_centroids"
    )
    logger.success("Segment centroids saved", segments=centroids.count())

    # ── Step 4: Extract Dominant Preferences per Segment ─────────────
    pref_df = spark.sql(f"""
        WITH cat_counts AS (
          SELECT segment_id, preferred_category, COUNT(customer_id) AS cnt,
                 ROW_NUMBER() OVER (PARTITION BY segment_id ORDER BY COUNT(customer_id) DESC) AS rn
          FROM v_customer_behavior_segments
          GROUP BY segment_id, preferred_category
        ),
        store_counts AS (
          SELECT segment_id, preferred_store_type, COUNT(customer_id) AS cnt,
                 ROW_NUMBER() OVER (PARTITION BY segment_id ORDER BY COUNT(customer_id) DESC) AS rn
          FROM v_customer_behavior_segments
          GROUP BY segment_id, preferred_store_type
        )
        SELECT
          c.segment_id,
          c.preferred_category  AS dominant_category,
          s.preferred_store_type AS dominant_store_type
        FROM cat_counts  c
        JOIN store_counts s ON c.segment_id = s.segment_id
        WHERE c.rn = 1 AND s.rn = 1
        ORDER BY c.segment_id
    """).withColumn("inference_run_id", lit(run_id))

    pref_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
        f"{catalog}.{gold}.segment_preferences"
    )
    logger.success("Segment preferences saved")

    # ── Step 5: Register Unified Segment Insights View ────────────────
    spark.sql(f"""
        CREATE OR REPLACE VIEW {catalog}.{gold}.v_segment_insights AS
        SELECT
            c.segment_id,
            c.segment_label,
            c.customer_count,
            c.avg_total_spend,
            c.avg_total_orders,
            c.avg_order_value,
            c.avg_recency_days,
            c.promo_usage_pct,
            c.avg_loyalty_points,
            c.avg_customer_tenure_days,
            p.dominant_category,
            p.dominant_store_type,
            c.inference_run_id,
            c.inference_time
        FROM {catalog}.{gold}.segment_centroids   c
        JOIN {catalog}.{gold}.segment_preferences p ON c.segment_id = p.segment_id
        ORDER BY c.segment_id
    """)
    logger.success("Unified SQL view registered",
                   view=f"{catalog}.{gold}.v_segment_insights")

    logger.success("Batch Inference & Profiling complete")


if __name__ == "__main__":
    main()
