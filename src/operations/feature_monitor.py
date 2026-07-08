# =====================================================================
# Customer Segmentation — Operations: Feature Drift Monitor
# =====================================================================
# Compares the current Gold customer_features distribution against
# the previous run's snapshot to detect feature drift.
# Logs drift scores to operations.feature_drift_log.
# =====================================================================

import sys
import uuid
from pathlib import Path
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType,
    DateType, TimestampType
)

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from src.shared.utils.config_loader import load_config, add_project_to_path
from src.shared.logger.pipeline_logger import PipelineLogger

add_project_to_path()

# Features to monitor for drift
MONITORED_FEATURES = [
    "total_orders", "total_spend", "avg_order_value",
    "recency_days", "promo_use_ratio", "loyalty_points",
]

DRIFT_ALERT_THRESHOLD_PCT = 20.0  # alert if mean shifts >20%


def main():
    spark = SparkSession.builder.getOrCreate()
    cfg     = load_config()
    catalog = cfg["pipeline"]["catalog"]
    gold    = cfg["pipeline"]["gold_schema"]
    ops     = cfg["pipeline"]["operations_schema"]
    run_id  = str(uuid.uuid4())
    today   = datetime.now(timezone.utc).date()

    logger = PipelineLogger(module="feature_monitor", run_id=run_id)
    logger.info("Feature Drift Monitor started", catalog=catalog)

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {catalog}.{ops}.feature_drift_log
        (drift_id STRING, run_id STRING, run_date DATE, feature_name STRING,
         current_mean DOUBLE, baseline_mean DOUBLE, drift_pct DOUBLE,
         alert_triggered STRING, created_at TIMESTAMP)
        USING DELTA
    """)

    current_df = spark.table(f"{catalog}.{gold}.customer_features")

    # Compute baseline: average of previous run's means from drift log
    drift_log = spark.table(f"{catalog}.{ops}.feature_drift_log")
    has_baseline = drift_log.count() > 0

    drift_rows = []
    for feature in MONITORED_FEATURES:
        current_mean_row = current_df.agg(F.avg(feature).alias("mean")).collect()[0]
        current_mean = float(current_mean_row["mean"] or 0.0)

        if has_baseline:
            baseline_row = (
                drift_log
                .filter(F.col("feature_name") == feature)
                .orderBy(F.col("run_date").desc())
                .limit(1)
                .select("current_mean")
                .collect()
            )
            baseline_mean = float(baseline_row[0]["current_mean"]) if baseline_row else current_mean
        else:
            baseline_mean = current_mean  # first run — no drift possible

        if baseline_mean != 0:
            drift_pct = abs((current_mean - baseline_mean) / baseline_mean) * 100
        else:
            drift_pct = 0.0

        alert = "YES" if drift_pct > DRIFT_ALERT_THRESHOLD_PCT else "NO"

        if alert == "YES":
            logger.warn("Feature drift alert", feature=feature,
                        current_mean=round(current_mean, 4),
                        baseline_mean=round(baseline_mean, 4),
                        drift_pct=round(drift_pct, 2))

        drift_rows.append({
            "drift_id":        str(uuid.uuid4()),
            "run_id":          run_id,
            "run_date":        today,
            "feature_name":    feature,
            "current_mean":    current_mean,
            "baseline_mean":   baseline_mean,
            "drift_pct":       round(drift_pct, 4),
            "alert_triggered": alert,
            "created_at":      datetime.now(timezone.utc),
        })

    schema = StructType([
        StructField("drift_id",        StringType(), False),
        StructField("run_id",          StringType(), False),
        StructField("run_date",        DateType(),   True),
        StructField("feature_name",    StringType(), True),
        StructField("current_mean",    DoubleType(), True),
        StructField("baseline_mean",   DoubleType(), True),
        StructField("drift_pct",       DoubleType(), True),
        StructField("alert_triggered", StringType(), True),
        StructField("created_at",      TimestampType(), True),
    ])

    spark.createDataFrame(drift_rows, schema=schema).write.mode("append").saveAsTable(
        f"{catalog}.{ops}.feature_drift_log"
    )

    alerts = sum(1 for r in drift_rows if r["alert_triggered"] == "YES")
    logger.success("Feature drift monitoring complete",
                   features_checked=len(MONITORED_FEATURES), alerts=alerts)


if __name__ == "__main__":
    main()
