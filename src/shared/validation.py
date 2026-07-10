# =====================================================================
# Customer Segmentation — Shared: Data Validation Helpers
# =====================================================================
# General-purpose database validation checks for validating target Delta tables.
# =====================================================================

from pyspark.sql import DataFrame
from pyspark.sql.functions import col

def validate_dataframe_not_empty(df: DataFrame, table_name: str) -> int:
    """Verifies that the DataFrame has rows. Returns row count if valid."""
    row_count = df.count()
    if row_count == 0:
        raise ValueError(f"Validation failed: Table '{table_name}' is empty.")
    return row_count

def validate_required_columns(df: DataFrame, required_cols: list, table_name: str):
    """Verifies that all required columns are present in the DataFrame schema."""
    df_cols = df.columns
    missing_cols = [c for c in required_cols if c not in df_cols]
    if missing_cols:
        raise ValueError(
            f"Validation failed: Table '{table_name}' is missing required columns: {missing_cols}"
        )

def check_null_keys(df: DataFrame, primary_key: str, table_name: str) -> int:
    """Checks for null values in the primary key column. Returns count of null records."""
    null_count = df.filter(col(primary_key).isNull()).count()
    if null_count > 0:
        raise ValueError(
            f"Validation failed: Table '{table_name}' contains {null_count} null keys in column '{primary_key}'"
        )
    return null_count
