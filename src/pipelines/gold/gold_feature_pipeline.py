# =====================================================================
# Customer Segmentation — Gold: Customer Feature Engineering Pipeline
# =====================================================================
# Responsibility: Aggregates Silver tables into a reusable, versioned
# Customer Feature View in the Gold layer.
#
# Improvements over v1 (03_silver_to_gold_features.py):
#   - Config-driven catalog/schema; no hardcoded strings
#   - Adds pipeline_run_id, feature_generation_time, feature_set_version
#     columns for lineage and auditability
#   - Null-safety assertions before writing
#   - Logs feature count, customer count, duration to feature_metrics
#   - Structured logging throughout
# =====================================================================

import sys
import uuid
import time
from pathlib import Path
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, lit, count, sum as _sum, avg, min as _min, max as _max,
    datediff, when, coalesce, current_timestamp
)
from pyspark.sql.window import Window
from pyspark.sql.functions import row_number
from pyspark.sql.types import (
    StructType, StructField, StringType, LongType, IntegerType,
    DoubleType, DateType, TimestampType
)

sys.path.insert(0, str(Path(__file__).resolve().parents[3]))
from src.shared.utils.config_loader import load_config, add_project_to_path
from src.shared.logger.pipeline_logger import PipelineLogger

add_project_to_path()

FEATURE_SET_VERSION = "1.0.0"


def log_feature_metric(spark, catalog, ops, run_id, module, customer_count, feature_count, duration, status):
    schema = StructType([
        StructField("metric_id",        StringType(),  False),
        StructField("run_id",           StringType(),  False),
        StructField("run_date",         DateType(),    True),
        StructField("feature_module",   StringType(),  True),
        StructField("customer_count",   LongType(),    True),
        StructField("feature_count",    IntegerType(), True),
        StructField("duration_seconds", DoubleType(),  True),
        StructField("status",           StringType(),  True),
        StructField("created_at",       TimestampType(), True),
    ])
    row = [{"metric_id": str(uuid.uuid4()), "run_id": run_id,
            "run_date": datetime.now(timezone.utc).date(), "feature_module": module,
            "customer_count": int(customer_count), "feature_count": int(feature_count),
            "duration_seconds": round(duration, 2), "status": status,
            "created_at": datetime.now(timezone.utc)}]
    spark.createDataFrame(row, schema=schema).write.mode("append").saveAsTable(
        f"{catalog}.{ops}.feature_metrics"
    )


def main():
    spark = SparkSession.builder.getOrCreate()
    cfg = load_config()
    catalog = cfg["pipeline"]["catalog"]
    silver  = cfg["pipeline"]["silver_schema"]
    gold    = cfg["pipeline"]["gold_schema"]
    ops     = cfg["pipeline"]["operations_schema"]
    run_id  = str(uuid.uuid4())

    logger = PipelineLogger(module="gold_feature_pipeline", run_id=run_id)
    logger.info("Gold Feature Engineering Pipeline started", catalog=catalog)

    t_total = time.time()

    # ── Step 1: Fetch key timestamps ──────────────────────────────────
    max_order_date = (
        spark.table(f"{catalog}.{silver}.orders")
        .select(_max("order_date")).collect()[0][0]
    )
    logger.info("Reference date resolved", max_order_date=str(max_order_date))

    # ── Step 2: RFM Transactional Metrics ────────────────────────────
    orders_agg = (
        spark.table(f"{catalog}.{silver}.orders")
        .groupBy("customer_id")
        .agg(
            count("order_id").alias("total_orders"),
            _sum("total_amount").alias("total_spend"),
            avg("total_amount").alias("avg_order_value"),
            _min(datediff(lit(max_order_date), col("order_date"))).alias("recency_days"),
            _sum(when(col("promotion_id").isNotNull(), 1).otherwise(0)).alias("promo_orders"),
        )
        .withColumn("promo_use_ratio",
                    coalesce(col("promo_orders") / col("total_orders"), lit(0.0)))
    )

    # ── Step 3: Preferred Store Channel ──────────────────────────────
    order_stores = (
        spark.table(f"{catalog}.{silver}.orders")
        .join(spark.table(f"{catalog}.{silver}.ref_stores"), "store_id")
        .groupBy("customer_id", "store_type")
        .agg(count("order_id").alias("store_orders"))
    )
    store_window = Window.partitionBy("customer_id").orderBy(col("store_orders").desc())
    preferred_store = (
        order_stores.withColumn("rn", row_number().over(store_window))
        .filter("rn = 1")
        .select("customer_id", col("store_type").alias("preferred_store_type"))
    )

    # ── Step 4: Preferred Product Category ───────────────────────────
    item_category = (
        spark.table(f"{catalog}.{silver}.order_items")
        .join(spark.table(f"{catalog}.{silver}.products"), "product_id")
        .join(spark.table(f"{catalog}.{silver}.product_categories"), "category_id")
        .join(spark.table(f"{catalog}.{silver}.orders"), "order_id")
        .groupBy("customer_id", "category_name")
        .agg(_sum("line_total").alias("category_spend"))
    )
    cat_window = Window.partitionBy("customer_id").orderBy(col("category_spend").desc())
    preferred_cat = (
        item_category.withColumn("rn", row_number().over(cat_window))
        .filter("rn = 1")
        .select("customer_id", col("category_name").alias("preferred_category"))
    )

    # ── Step 5: Customer Profile, Loyalty & Address ───────────────────
    cust_base = (
        spark.table(f"{catalog}.{silver}.customers")
        .select(
            "customer_id",
            col("signup_date"),
            datediff(lit(max_order_date), col("signup_date")).alias("tenure_days"),
            col("lifecycle_status"),
        )
    )

    loyalty_info = (
        spark.table(f"{catalog}.{silver}.loyalty_program")
        .select(
            "customer_id",
            col("loyalty_tier"),
            col("current_points").alias("loyalty_points"),
            datediff(lit(max_order_date), col("joined_at")).alias("loyalty_tenure_days"),
            when(col("loyalty_tier") == "platinum", 4)
            .when(col("loyalty_tier") == "gold", 3)
            .when(col("loyalty_tier") == "silver", 2)
            .otherwise(1).alias("loyalty_tier_code"),
        )
    )

    default_address = (
        spark.table(f"{catalog}.{silver}.customer_addresses")
        .filter(col("is_default") == True)   # noqa: E712
        .select("customer_id", "city", "state")
    )

    # ── Step 6: Assemble Gold Feature View ────────────────────────────
    gold_features = (
        cust_base
        .join(orders_agg,      "customer_id", "inner")
        .join(preferred_store, "customer_id", "left")
        .join(preferred_cat,   "customer_id", "left")
        .join(loyalty_info,    "customer_id", "left")
        .join(default_address, "customer_id", "left")
        .select(
            col("customer_id"),
            col("tenure_days"),
            col("lifecycle_status"),
            col("total_orders"),
            col("total_spend"),
            col("avg_order_value"),
            col("recency_days"),
            col("promo_orders"),
            col("promo_use_ratio"),
            coalesce(col("preferred_store_type"), lit("unknown")).alias("preferred_store_type"),
            coalesce(col("preferred_category"),   lit("unknown")).alias("preferred_category"),
            coalesce(col("loyalty_tier"),         lit("non-member")).alias("loyalty_tier"),
            coalesce(col("loyalty_points"),       lit(0)).alias("loyalty_points"),
            coalesce(col("loyalty_tenure_days"),  lit(0)).alias("loyalty_tenure_days"),
            coalesce(col("loyalty_tier_code"),    lit(0)).alias("loyalty_tier_code"),
            col("city").alias("customer_city"),
            col("state").alias("customer_state"),
            # Lineage columns
            lit(run_id).alias("pipeline_run_id"),
            lit(FEATURE_SET_VERSION).alias("feature_set_version"),
            current_timestamp().alias("feature_generation_time"),
        )
    )

    # ── Step 7: Null-safety assertion ─────────────────────────────────
    null_ids = gold_features.filter(col("customer_id").isNull()).count()
    if null_ids > 0:
        logger.error("Null customer_id rows detected before Gold write", count=null_ids)
        raise RuntimeError(
            f"{null_ids} rows with null customer_id found in Gold features. Aborting write."
        )

    # ── Step 8: Write Gold Table ──────────────────────────────────────
    t0 = time.time()
    gold_features.write.format("delta").mode("overwrite").saveAsTable(
        f"{catalog}.{gold}.customer_features"
    )
    customer_count = gold_features.count()
    feature_count  = len([
        c for c in gold_features.columns
        if c not in ("pipeline_run_id", "feature_set_version", "feature_generation_time")
    ])
    duration = time.time() - t0

    log_feature_metric(spark, catalog, ops, run_id, "gold_feature_pipeline",
                       customer_count, feature_count, duration, "SUCCESS")
    logger.success("Gold customer_features written",
                   rows=customer_count, features=feature_count,
                   duration_s=round(duration, 2))

    total_duration = time.time() - t_total
    logger.success("Gold Feature Engineering Pipeline complete",
                   total_duration_s=round(total_duration, 2))


if __name__ == "__main__":
    main()
