import uuid
from datetime import datetime, timezone
from typing import Tuple, List, Dict
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

def validate_null_keys(
    df: DataFrame,
    key_cols: List[str],
    source_table: str,
    run_id: str,
    record_key_col: str = None
) -> Tuple[DataFrame, List[Dict]]:
    """
    Ensures key columns are not null. Returns (valid_df, list_of_violations).
    """
    violations = []
    
    # Build filter for null keys
    null_filter = None
    for c in key_cols:
        cond = F.col(c).isNull()
        null_filter = cond if null_filter is None else (null_filter | cond)
        
    if null_filter is None:
        return df, violations
        
    invalid_df = df.filter(null_filter)
    valid_df = df.filter(~null_filter)
    
    invalid_count = invalid_df.count()
    if invalid_count > 0:
        rows = invalid_df.limit(500).collect()
        for row in rows:
            # Resolve key to identify the record
            record_key = str(row[record_key_col]) if record_key_col and row[record_key_col] is not None else "(unknown_key)"
            violations.append({
                "rejection_id": str(uuid.uuid4()),
                "run_id": run_id,
                "run_date": datetime.now(timezone.utc).date(),
                "source_table": source_table,
                "rule_name": f"null_keys_{'_'.join(key_cols)}",
                "violation_reason": f"Required key columns {key_cols} are null",
                "record_key": record_key,
                "created_at": datetime.now(timezone.utc),
            })
            
    return valid_df, violations
