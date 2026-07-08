# =====================================================================
# Customer Segmentation — Silver Conformation Pipeline
# =====================================================================
# Responsibility: Standardizes, validates, and conforms raw Bronze
# Delta tables into the Silver layer.
#
# Improvements over v1 (02_bronze_to_silver.py):
#   - Config-driven catalog/schema (no hardcoded "retail_dev")
#   - Per-entity DQ checks via quality_rules.py
#   - Business rule checks via business_rules.py
#   - Rejected rows quarantined to operations.rejected_records
#   - Structured logging to operations.pipeline_execution_log
#   - Retry-friendly: runs idempotently with OVERWRITE mode
# =====================================================================

import sys
import uuid
import time
from pathlib import Path
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lower, trim, when, coalesce, lit

sys.path.insert(0, str(Path(__file__).resolve().parents[3]))
from src.shared.utils.config_loader import load_config, add_project_to_path
from src.shared.logger.pipeline_logger import PipelineLogger
from src.pipelines.silver.validation.quality_rules import run_checks, write_rejected_records
from src.pipelines.silver.validation.business_rules import run_all_business_rules

add_project_to_path()


def log_execution(spark, catalog, ops, run_id, task, table, status, rows, duration, msg=""):
    from pyspark.sql.types import (
        StructType, StructField, StringType, LongType, DoubleType, DateType, TimestampType
    )
    schema = StructType([
        StructField("log_id",           StringType(),    False),
        StructField("run_id",           StringType(),    False),
        StructField("run_date",         DateType(),      True),
        StructField("task_name",        StringType(),    True),
        StructField("table_name",       StringType(),    True),
        StructField("status",           StringType(),    True),
        StructField("rows_processed",   LongType(),      True),
        StructField("duration_seconds", DoubleType(),    True),
        StructField("message",          StringType(),    True),
        StructField("created_at",       TimestampType(), True),
    ])
    row = [{"log_id": str(uuid.uuid4()), "run_id": run_id,
            "run_date": datetime.now(timezone.utc).date(), "task_name": task,
            "table_name": table, "status": status, "rows_processed": int(rows),
            "duration_seconds": round(duration, 2), "message": msg,
            "created_at": datetime.now(timezone.utc)}]
    spark.createDataFrame(row, schema=schema).write.mode("append").saveAsTable(
        f"{catalog}.{ops}.pipeline_execution_log"
    )


def main():
    spark = SparkSession.builder.getOrCreate()
    cfg = load_config()
    catalog = cfg["pipeline"]["catalog"]
    bronze  = cfg["pipeline"]["bronze_schema"]
    silver  = cfg["pipeline"]["silver_schema"]
    ops     = cfg["pipeline"]["operations_schema"]
    dq_cfg  = cfg.get("silver", {})
    run_id  = str(uuid.uuid4())

    logger = PipelineLogger(module="silver_pipeline", run_id=run_id)
    logger.info("Silver conformation pipeline started", catalog=catalog)

    written_tables = {}

    # ── 1. Clean Customers ────────────────────────────────────────────
    t0 = time.time()
    logger.info("Conforming customers table...")
    bronze_cust = spark.table(f"{catalog}.{bronze}.customers")
    silver_cust = bronze_cust.select(
        col("customer_id"),
        trim(col("first_name")).alias("first_name"),
        trim(col("last_name")).alias("last_name"),
        lower(trim(col("email"))).alias("email"),
        trim(col("phone_number")).alias("phone_number"),
        col("signup_channel"),
        col("signup_date"),
        coalesce(col("lifecycle_status"), lit("active")).alias("lifecycle_status"),
        coalesce(col("consent_marketing"), lit(False)).alias("consent_marketing"),
        coalesce(col("consent_data_proc"), lit(True)).alias("consent_data_proc"),
        col("created_at"),
        col("updated_at"),
    )
    passed, rejected = run_checks(silver_cust, "customers", run_id, spark)
    write_rejected_records(spark, rejected, catalog, ops)
    passed.write.format("delta").mode("overwrite").saveAsTable(f"{catalog}.{silver}.customers")
    count = passed.count()
    log_execution(spark, catalog, ops, run_id, "silver_pipeline",
                  f"{silver}.customers", "SUCCESS", count, time.time() - t0)
    logger.success("customers conformed", rows=count, rejected=rejected.count())
    written_tables["customers"] = passed

    # ── 2. Clean Customer Addresses ───────────────────────────────────
    t0 = time.time()
    logger.info("Conforming customer_addresses table...")
    bronze_addr = spark.table(f"{catalog}.{bronze}.customer_addresses")
    silver_addr = bronze_addr.select(
        col("address_id"), col("customer_id"), col("address_type"),
        trim(col("address_line1")).alias("address_line1"),
        trim(col("address_line2")).alias("address_line2"),
        trim(col("city")).alias("city"),
        trim(col("state")).alias("state"),
        trim(col("postal_code")).alias("postal_code"),
        col("country_id"),
        coalesce(col("is_default"), lit(False)).alias("is_default"),
        col("created_at"),
    )
    silver_addr.write.format("delta").mode("overwrite").saveAsTable(f"{catalog}.{silver}.customer_addresses")
    count = silver_addr.count()
    log_execution(spark, catalog, ops, run_id, "silver_pipeline",
                  f"{silver}.customer_addresses", "SUCCESS", count, time.time() - t0)
    logger.success("customer_addresses conformed", rows=count)

    # ── 3. Clean Loyalty Program ──────────────────────────────────────
    t0 = time.time()
    logger.info("Conforming loyalty_program table...")
    bronze_loy = spark.table(f"{catalog}.{bronze}.loyalty_program")
    silver_loy = bronze_loy.select(
        col("loyalty_id"), col("customer_id"),
        coalesce(col("loyalty_tier"), lit("bronze")).alias("loyalty_tier"),
        when(col("current_points") < 0, 0).otherwise(
            coalesce(col("current_points"), lit(0))
        ).alias("current_points"),
        col("joined_at"),
    )
    passed, rejected = run_checks(silver_loy, "loyalty_program", run_id, spark)
    write_rejected_records(spark, rejected, catalog, ops)
    passed.write.format("delta").mode("overwrite").saveAsTable(f"{catalog}.{silver}.loyalty_program")
    count = passed.count()
    log_execution(spark, catalog, ops, run_id, "silver_pipeline",
                  f"{silver}.loyalty_program", "SUCCESS", count, time.time() - t0)
    logger.success("loyalty_program conformed", rows=count)

    # ── 4. Clean Products & Categories ───────────────────────────────
    t0 = time.time()
    logger.info("Conforming products & categories...")
    bronze_cat = spark.table(f"{catalog}.{bronze}.product_categories")
    silver_cat = bronze_cat.select(
        col("category_id"), col("parent_category_id"),
        trim(col("category_name")).alias("category_name"),
    )
    silver_cat.write.format("delta").mode("overwrite").saveAsTable(f"{catalog}.{silver}.product_categories")

    bronze_prod = spark.table(f"{catalog}.{bronze}.products")
    silver_prod = bronze_prod.select(
        col("product_id"), col("sku"),
        trim(col("product_name")).alias("product_name"),
        col("brand_id"), col("category_id"), col("product_type"),
        coalesce(col("status"), lit("active")).alias("status"),
        col("base_price").cast("decimal(12,2)").alias("base_price"),
        col("currency_id"), col("repurchase_cycle_days"),
    )
    silver_prod.write.format("delta").mode("overwrite").saveAsTable(f"{catalog}.{silver}.products")
    count = silver_prod.count()
    log_execution(spark, catalog, ops, run_id, "silver_pipeline",
                  f"{silver}.products", "SUCCESS", count, time.time() - t0)
    logger.success("products & categories conformed", rows=count)

    # ── 5. Clean Orders & Order Items ─────────────────────────────────
    t0 = time.time()
    logger.info("Conforming orders & order_items...")
    bronze_stores = spark.table(f"{catalog}.{bronze}.ref_stores")
    bronze_promos = spark.table(f"{catalog}.{bronze}.promotions")
    silver_stores = bronze_stores.select(
        col("store_id"), trim(col("store_name")).alias("store_name"),
        col("store_type"), col("city"), col("state"), col("country_id"),
    )
    silver_stores.write.format("delta").mode("overwrite").saveAsTable(f"{catalog}.{silver}.ref_stores")

    silver_promos = bronze_promos.select(
        col("promotion_id"), trim(col("promo_name")).alias("promo_name"),
        col("discount_type"),
        col("discount_value").cast("decimal(12,2)").alias("discount_value"),
        col("min_order_value").cast("decimal(12,2)").alias("min_order_value"),
    )
    silver_promos.write.format("delta").mode("overwrite").saveAsTable(f"{catalog}.{silver}.promotions")

    bronze_ord = spark.table(f"{catalog}.{bronze}.orders")
    silver_ord = bronze_ord.select(
        col("order_id"), col("customer_id"), col("order_date"), col("channel"),
        col("order_status_id"),
        col("total_amount").cast("decimal(12,2)").alias("total_amount"),
        col("currency_id"), col("shipping_address_id"), col("billing_address_id"),
        col("store_id"), col("promotion_id"),
    )
    passed_ord, rejected_ord = run_checks(silver_ord, "orders", run_id, spark)
    write_rejected_records(spark, rejected_ord, catalog, ops)
    passed_ord.write.format("delta").mode("overwrite").saveAsTable(f"{catalog}.{silver}.orders")
    written_tables["orders"] = passed_ord

    bronze_itm = spark.table(f"{catalog}.{bronze}.order_items")
    silver_itm = bronze_itm.select(
        col("order_item_id"), col("order_id"), col("product_id"), col("quantity"),
        col("unit_price").cast("decimal(12,2)").alias("unit_price"),
        col("line_total").cast("decimal(12,2)").alias("line_total"),
    )
    passed_itm, rejected_itm = run_checks(silver_itm, "order_items", run_id, spark)
    write_rejected_records(spark, rejected_itm, catalog, ops)
    passed_itm.write.format("delta").mode("overwrite").saveAsTable(f"{catalog}.{silver}.order_items")
    written_tables["order_items"] = passed_itm

    ord_count = passed_ord.count()
    itm_count = passed_itm.count()
    log_execution(spark, catalog, ops, run_id, "silver_pipeline",
                  f"{silver}.orders", "SUCCESS", ord_count, time.time() - t0)
    logger.success("orders conformed", rows=ord_count, rejected=rejected_ord.count())
    logger.success("order_items conformed", rows=itm_count, rejected=rejected_itm.count())

    # ── 6. Business Rules Check ───────────────────────────────────────
    logger.info("Running business rules integrity checks...")
    abort_on_br = dq_cfg.get("abort_on_br_failure", False)
    rules_passed = run_all_business_rules(
        spark, written_tables, catalog, ops, run_id, abort_on_failure=abort_on_br
    )
    if not rules_passed:
        logger.warn("Business rule violations detected; see rejected_records table.")
    else:
        logger.success("All business rules passed.")

    logger.success("Silver Conformation Pipeline complete", catalog=catalog)


if __name__ == "__main__":
    main()
