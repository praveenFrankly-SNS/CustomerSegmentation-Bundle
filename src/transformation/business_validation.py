import uuid
from datetime import datetime, timezone
from typing import Tuple, List, Dict
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

def validate_email_format(
    df: DataFrame,
    email_col: str,
    source_table: str,
    run_id: str,
    record_key_col: str
) -> Tuple[DataFrame, List[Dict]]:
    """
    Validates email format using regex. Returns (valid_df, list_of_violations).
    """
    email_regex = r"^[^@\s]+@[^@\s]+\.[^@\s]+$"
    invalid_df = df.filter(~F.col(email_col).rlike(email_regex) & F.col(email_col).isNotNull())
    valid_df = df.filter(F.col(email_col).rlike(email_regex) | F.col(email_col).isNull())
    
    violations = []
    invalid_count = invalid_df.count()
    if invalid_count > 0:
        rows = invalid_df.limit(500).collect()
        for row in rows:
            violations.append({
                "rejection_id": str(uuid.uuid4()),
                "run_id": run_id,
                "run_date": datetime.now(timezone.utc).date(),
                "source_table": source_table,
                "rule_name": "invalid_email_format",
                "violation_reason": f"Email format is invalid: {row[email_col]}",
                "record_key": str(row[record_key_col]),
                "created_at": datetime.now(timezone.utc),
            })
    return valid_df, violations

def validate_no_future_dates(
    df: DataFrame,
    date_cols: List[str],
    source_table: str,
    run_id: str,
    record_key_col: str
) -> Tuple[DataFrame, List[Dict]]:
    """
    Validates that dates are not in the future.
    """
    violations = []
    current_df = df
    
    for c in date_cols:
        invalid_filter = F.col(c) > F.current_date()
        invalid_df = current_df.filter(invalid_filter)
        current_df = current_df.filter(~invalid_filter | F.col(c).isNull())
        
        invalid_count = invalid_df.count()
        if invalid_count > 0:
            rows = invalid_df.limit(500).collect()
            for row in rows:
                violations.append({
                    "rejection_id": str(uuid.uuid4()),
                    "run_id": run_id,
                    "run_date": datetime.now(timezone.utc).date(),
                    "source_table": source_table,
                    "rule_name": f"future_{c}",
                    "violation_reason": f"Date {c} is in the future: {row[c]}",
                    "record_key": str(row[record_key_col]),
                    "created_at": datetime.now(timezone.utc),
                })
    return current_df, violations

def validate_positive_values(
    df: DataFrame,
    numeric_cols: List[str],
    source_table: str,
    run_id: str,
    record_key_col: str,
    allow_zero: bool = False
) -> Tuple[DataFrame, List[Dict]]:
    """
    Validates that numeric columns are greater than 0 (or >= 0 if allow_zero=True).
    """
    violations = []
    current_df = df
    
    for c in numeric_cols:
        if allow_zero:
            invalid_filter = F.col(c) < 0
            reason = f"Value {c} is negative"
        else:
            invalid_filter = F.col(c) <= 0
            reason = f"Value {c} must be positive (>0)"
            
        invalid_df = current_df.filter(invalid_filter | F.col(c).isNull())
        current_df = current_df.filter(~invalid_filter & F.col(c).isNotNull())
        
        invalid_count = invalid_df.count()
        if invalid_count > 0:
            rows = invalid_df.limit(500).collect()
            for row in rows:
                violations.append({
                    "rejection_id": str(uuid.uuid4()),
                    "run_id": run_id,
                    "run_date": datetime.now(timezone.utc).date(),
                    "source_table": source_table,
                    "rule_name": f"invalid_numeric_{c}",
                    "violation_reason": f"{reason}: {row[c]}",
                    "record_key": str(row[record_key_col]),
                    "created_at": datetime.now(timezone.utc),
                })
    return current_df, violations
