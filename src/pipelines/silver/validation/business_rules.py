# =====================================================================
# Customer Segmentation — Silver: Business Rules Validation
# =====================================================================
# Performs referential integrity checks across Silver entities.
# Violations are logged to operations.rejected_records.
# =====================================================================

import uuid
from datetime import datetime, timezone
from typing import List, Dict

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


def check_order_customer_integrity(
    silver_orders: DataFrame,
    silver_customers: DataFrame,
    run_id: str,
) -> List[Dict]:
    """
    Ensures every order.customer_id exists in silver.customers.
    Returns a list of violation dicts for logging.
    """
    orphan_orders = (
        silver_orders.alias("o")
        .join(silver_customers.alias("c"), "customer_id", "left_anti")
        .select(F.col("order_id"), F.col("customer_id"))
    )
    count = orphan_orders.count()
    violations = []
    if count > 0:
        rows = orphan_orders.limit(500).collect()
        for row in rows:
            violations.append({
                "rejection_id":     str(uuid.uuid4()),
                "run_id":           run_id,
                "run_date":         datetime.now(timezone.utc).date(),
                "source_table":     "orders",
                "rule_name":        "orphan_order_customer_id",
                "violation_reason": "order.customer_id not found in silver.customers",
                "record_key":       str(row["order_id"]),
                "created_at":       datetime.now(timezone.utc),
            })
    return violations


def check_order_items_integrity(
    silver_order_items: DataFrame,
    silver_orders: DataFrame,
    run_id: str,
) -> List[Dict]:
    """
    Ensures every order_item.order_id exists in silver.orders.
    """
    orphan_items = (
        silver_order_items.alias("i")
        .join(silver_orders.alias("o"), "order_id", "left_anti")
        .select(F.col("order_item_id"), F.col("order_id"))
    )
    count = orphan_items.count()
    violations = []
    if count > 0:
        rows = orphan_items.limit(500).collect()
        for row in rows:
            violations.append({
                "rejection_id":     str(uuid.uuid4()),
                "run_id":           run_id,
                "run_date":         datetime.now(timezone.utc).date(),
                "source_table":     "order_items",
                "rule_name":        "orphan_order_item_order_id",
                "violation_reason": "order_item.order_id not found in silver.orders",
                "record_key":       str(row["order_item_id"]),
                "created_at":       datetime.now(timezone.utc),
            })
    return violations


def run_all_business_rules(
    spark: SparkSession,
    silver_tables: Dict[str, DataFrame],
    catalog: str,
    ops_schema: str,
    run_id: str,
    abort_on_failure: bool = False,
) -> bool:
    """
    Runs all business rules checks and writes violations to quarantine.

    Args:
        spark:             Active SparkSession.
        silver_tables:     Dict of entity_name -> DataFrame.
        catalog:           UC catalog name.
        ops_schema:        Operations schema name.
        run_id:            Pipeline run UUID.
        abort_on_failure:  If True, raises RuntimeError on violations.

    Returns:
        True if all checks pass; False if violations found.
    """
    from pyspark.sql.types import (
        StructType, StructField, StringType, DateType, TimestampType
    )

    REJECTION_SCHEMA = StructType([
        StructField("rejection_id",     StringType(), False),
        StructField("run_id",           StringType(), False),
        StructField("run_date",         DateType(),   True),
        StructField("source_table",     StringType(), True),
        StructField("rule_name",        StringType(), True),
        StructField("violation_reason", StringType(), True),
        StructField("record_key",       StringType(), True),
        StructField("created_at",       TimestampType(), True),
    ])

    all_violations = []

    if "orders" in silver_tables and "customers" in silver_tables:
        all_violations += check_order_customer_integrity(
            silver_tables["orders"], silver_tables["customers"], run_id
        )

    if "order_items" in silver_tables and "orders" in silver_tables:
        all_violations += check_order_items_integrity(
            silver_tables["order_items"], silver_tables["orders"], run_id
        )

    if all_violations:
        reject_df = spark.createDataFrame(all_violations, schema=REJECTION_SCHEMA)
        reject_df.write.mode("append").saveAsTable(
            f"{catalog}.{ops_schema}.rejected_records"
        )
        msg = (
            f"{len(all_violations)} business rule violation(s) detected "
            f"and written to {catalog}.{ops_schema}.rejected_records"
        )
        if abort_on_failure:
            raise RuntimeError(msg)
        return False

    return True
