import uuid
from datetime import datetime, timezone
from typing import Tuple, List, Dict
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import (
    StructType, StructField, StringType, DateType, TimestampType, LongType, DoubleType
)
from src.transformation.schema_validation import validate_null_keys
from src.transformation.business_validation import validate_email_format, validate_no_future_dates, validate_positive_values
from src.transformation.deduplication import remove_duplicates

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

def log_dq_report(
    spark: SparkSession,
    catalog: str,
    ops_schema: str,
    run_id: str,
    table_name: str,
    stage: str,
    records_read: int,
    records_written: int,
    duplicates: int,
    invalid_records: int,
    status: str = "SUCCESS",
    error_message: str = ""
):
    """
    Logs data quality execution details to operations.data_quality_report.
    """
    quality_score = float(records_written) / float(records_read) if records_read > 0 else 1.0
    
    schema = StructType([
        StructField("report_id",        StringType(),    False),
        StructField("run_id",           StringType(),    False),
        StructField("run_date",         DateType(),      True),
        StructField("table_name",       StringType(),    True),
        StructField("stage",            StringType(),    True),
        StructField("execution_time",   TimestampType(), True),
        StructField("status",           StringType(),    True),
        StructField("records_read",     LongType(),      True),
        StructField("records_written",  LongType(),      True),
        StructField("duplicates",       LongType(),      True),
        StructField("invalid_records",  LongType(),      True),
        StructField("quality_score",    DoubleType(),    True),
        StructField("error_message",    StringType(),    True),
        StructField("created_at",       TimestampType(), True),
    ])
    
    now = datetime.now(timezone.utc)
    row = [{
        "report_id": str(uuid.uuid4()),
        "run_id": run_id,
        "run_date": now.date(),
        "table_name": table_name,
        "stage": stage,
        "execution_time": now,
        "status": status,
        "records_read": int(records_read),
        "records_written": int(records_written),
        "duplicates": int(duplicates),
        "invalid_records": int(invalid_records),
        "quality_score": round(quality_score, 4),
        "error_message": error_message,
        "created_at": now
    }]
    
    spark.createDataFrame(row, schema=schema).write.mode("append").saveAsTable(
        f"{catalog}.{ops_schema}.data_quality_report"
    )

def run_entity_quality_checks(
    df: DataFrame,
    entity_name: str,
    run_id: str,
    spark: SparkSession
) -> Tuple[DataFrame, List[Dict], int]:
    """
    Orchestrates schema, business, and duplicate validations per entity.
    Returns (passed_df, list_of_rejection_dicts, duplicate_count).
    """
    violations = []
    
    # 1. Deduplicate
    if entity_name == "customers":
        dedup_cols = ["customer_id"]
    elif entity_name == "orders":
        dedup_cols = ["order_id"]
    elif entity_name == "order_items":
        dedup_cols = ["order_item_id"]
    elif entity_name == "loyalty_accounts":
        dedup_cols = ["loyalty_account_id"]
    elif entity_name == "products":
        dedup_cols = ["product_id"]
    else:
        dedup_cols = []
        
    if dedup_cols:
        df_dedup, duplicate_count = remove_duplicates(df, dedup_cols)
    else:
        df_dedup, duplicate_count = df, 0
        
    current_df = df_dedup
    
    # 2. Schema: Null key checks
    if entity_name == "customers":
        current_df, v_nulls = validate_null_keys(current_df, ["customer_id"], entity_name, run_id, "customer_id")
        violations.extend(v_nulls)
        # Business validations: email, registration date
        current_df, v_email = validate_email_format(current_df, "email", entity_name, run_id, "customer_id")
        violations.extend(v_email)
        current_df, v_dates = validate_no_future_dates(current_df, ["registration_date"], entity_name, run_id, "customer_id")
        violations.extend(v_dates)
        
    elif entity_name == "orders":
        current_df, v_nulls = validate_null_keys(current_df, ["order_id", "customer_id"], entity_name, run_id, "order_id")
        violations.extend(v_nulls)
        # Business validation: total_amount must be positive
        current_df, v_total = validate_positive_values(current_df, ["total_amount"], entity_name, run_id, "order_id")
        violations.extend(v_total)
        # Business validation: order_date not in future
        current_df, v_dates = validate_no_future_dates(current_df, ["order_date"], entity_name, run_id, "order_id")
        violations.extend(v_dates)
        
    elif entity_name == "order_items":
        current_df, v_nulls = validate_null_keys(current_df, ["order_item_id", "order_id", "product_id"], entity_name, run_id, "order_item_id")
        violations.extend(v_nulls)
        # Business validations: unit_price, quantity positive
        current_df, v_nums = validate_positive_values(current_df, ["unit_price", "quantity"], entity_name, run_id, "order_item_id")
        violations.extend(v_nums)
        
    elif entity_name == "loyalty_accounts":
        current_df, v_nulls = validate_null_keys(current_df, ["loyalty_account_id", "customer_id"], entity_name, run_id, "loyalty_account_id")
        violations.extend(v_nulls)
        # Business validation: loyalty_points positive (allow zero)
        current_df, v_points = validate_positive_values(current_df, ["loyalty_points"], entity_name, run_id, "loyalty_account_id", allow_zero=True)
        violations.extend(v_points)
        # Business validation: enrollment_date not in future
        current_df, v_dates = validate_no_future_dates(current_df, ["enrollment_date"], entity_name, run_id, "loyalty_account_id")
        violations.extend(v_dates)
        
    elif entity_name == "products":
        current_df, v_nulls = validate_null_keys(current_df, ["product_id"], entity_name, run_id, "product_id")
        violations.extend(v_nulls)
        current_df, v_price = validate_positive_values(current_df, ["unit_price"], entity_name, run_id, "product_id")
        violations.extend(v_price)
        
    return current_df, violations, duplicate_count

def write_violations_to_quarantine(
    spark: SparkSession,
    violations: List[Dict],
    catalog: str,
    ops_schema: str
):
    """
    Appends list of violation dicts to the quarantine table operations.rejected_records.
    """
    if not violations:
        return
        
    reject_df = spark.createDataFrame(violations, schema=REJECTION_SCHEMA)
    reject_df.write.mode("append").saveAsTable(
        f"{catalog}.{ops_schema}.rejected_records"
    )
