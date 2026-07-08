# =====================================================================
# Customer Segmentation — Silver: Data Quality Rules
# =====================================================================
# Defines per-entity DQ checks (null, range, format).
# Returns (passed_df, rejected_df) — bad rows are quarantined,
# not silently dropped.
# =====================================================================

import uuid
from datetime import datetime, timezone, date
from typing import Tuple

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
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


# ── Per-Entity Rule Definitions ────────────────────────────────────────

_ENTITY_RULES = {
    "customers": [
        {
            "rule_name":  "null_customer_id",
            "filter":     lambda df: df.filter(F.col("customer_id").isNull()),
            "reason":     "customer_id is null",
            "key_col":    None,
        },
        {
            "rule_name":  "invalid_email_format",
            "filter":     lambda df: df.filter(
                ~F.col("email").rlike(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")
            ),
            "reason":     "email does not match expected format",
            "key_col":    "customer_id",
        },
        {
            "rule_name":  "future_signup_date",
            "filter":     lambda df: df.filter(
                F.col("signup_date") > F.current_date()
            ),
            "reason":     "signup_date is in the future",
            "key_col":    "customer_id",
        },
    ],
    "orders": [
        {
            "rule_name":  "null_order_id",
            "filter":     lambda df: df.filter(F.col("order_id").isNull()),
            "reason":     "order_id is null",
            "key_col":    None,
        },
        {
            "rule_name":  "null_customer_id",
            "filter":     lambda df: df.filter(F.col("customer_id").isNull()),
            "reason":     "customer_id is null",
            "key_col":    "order_id",
        },
        {
            "rule_name":  "non_positive_total_amount",
            "filter":     lambda df: df.filter(
                F.col("total_amount").isNull() | (F.col("total_amount") <= 0)
            ),
            "reason":     "total_amount must be > 0",
            "key_col":    "order_id",
        },
        {
            "rule_name":  "null_order_date",
            "filter":     lambda df: df.filter(F.col("order_date").isNull()),
            "reason":     "order_date is null",
            "key_col":    "order_id",
        },
    ],
    "loyalty_program": [
        {
            "rule_name":  "negative_points",
            "filter":     lambda df: df.filter(F.col("current_points") < 0),
            "reason":     "current_points must be >= 0",
            "key_col":    "loyalty_id",
        },
        {
            "rule_name":  "invalid_loyalty_tier",
            "filter":     lambda df: df.filter(
                ~F.col("loyalty_tier").isin("bronze", "silver", "gold", "platinum")
            ),
            "reason":     "loyalty_tier must be one of: bronze, silver, gold, platinum",
            "key_col":    "loyalty_id",
        },
    ],
    "order_items": [
        {
            "rule_name":  "null_order_item_id",
            "filter":     lambda df: df.filter(F.col("order_item_id").isNull()),
            "reason":     "order_item_id is null",
            "key_col":    None,
        },
        {
            "rule_name":  "non_positive_quantity",
            "filter":     lambda df: df.filter(
                F.col("quantity").isNull() | (F.col("quantity") <= 0)
            ),
            "reason":     "quantity must be > 0",
            "key_col":    "order_item_id",
        },
        {
            "rule_name":  "non_positive_unit_price",
            "filter":     lambda df: df.filter(
                F.col("unit_price").isNull() | (F.col("unit_price") <= 0)
            ),
            "reason":     "unit_price must be > 0",
            "key_col":    "order_item_id",
        },
    ],
}


def run_checks(
    df: DataFrame,
    entity_name: str,
    run_id: str,
    spark: SparkSession,
) -> Tuple[DataFrame, DataFrame]:
    """
    Runs all DQ rules for a given entity.

    Args:
        df:          Input DataFrame to check.
        entity_name: Entity key (e.g. 'customers', 'orders').
        run_id:      Pipeline run UUID for lineage.
        spark:       Active SparkSession.

    Returns:
        (passed_df, rejected_df) — passed rows pass all checks;
        rejected rows contain at least one violation.
    """
    rules = _ENTITY_RULES.get(entity_name, [])
    if not rules:
        # No rules defined for entity; all rows pass
        empty_reject = spark.createDataFrame([], schema=REJECTION_SCHEMA)
        return df, empty_reject

    rejected_keys_union = None
    all_rejection_rows = []

    for rule in rules:
        violated = rule["filter"](df)
        count = violated.count()
        if count == 0:
            continue

        key_col = rule["key_col"]
        if key_col and key_col in df.columns:
            keys = [str(row[key_col]) for row in violated.select(key_col).collect()]
        else:
            keys = ["(no key)"] * count

        for key in keys:
            all_rejection_rows.append({
                "rejection_id":     str(uuid.uuid4()),
                "run_id":           run_id,
                "run_date":         datetime.now(timezone.utc).date(),
                "source_table":     entity_name,
                "rule_name":        rule["rule_name"],
                "violation_reason": rule["reason"],
                "record_key":       key,
                "created_at":       datetime.now(timezone.utc),
            })

        # Collect rejected key column values for exclusion
        if key_col and key_col in df.columns:
            bad_keys = violated.select(key_col)
            rejected_keys_union = (
                bad_keys if rejected_keys_union is None
                else rejected_keys_union.union(bad_keys)
            )

    if all_rejection_rows:
        rejected_df = spark.createDataFrame(all_rejection_rows, schema=REJECTION_SCHEMA)
    else:
        rejected_df = spark.createDataFrame([], schema=REJECTION_SCHEMA)

    # Exclude rejected rows from the passed set
    key_col = rules[0]["key_col"] if rules else None
    if rejected_keys_union is not None and key_col:
        rejected_keys_union = rejected_keys_union.distinct()
        passed_df = df.join(rejected_keys_union, on=key_col, how="left_anti")
    else:
        passed_df = df

    return passed_df, rejected_df


def write_rejected_records(
    spark: SparkSession,
    rejected_df: DataFrame,
    catalog: str,
    ops_schema: str,
):
    """Appends rejected records to the quarantine table."""
    if rejected_df.count() > 0:
        rejected_df.write.mode("append").saveAsTable(
            f"{catalog}.{ops_schema}.rejected_records"
        )
