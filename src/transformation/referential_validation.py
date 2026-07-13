import uuid
from datetime import datetime, timezone
from typing import Tuple, List, Dict
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

def validate_foreign_key(
    child_df: DataFrame,
    parent_df: DataFrame,
    join_key: str,
    source_table: str,
    parent_table_name: str,
    run_id: str,
    record_key_col: str
) -> Tuple[DataFrame, List[Dict]]:
    """
    Ensures child_df.join_key exists in parent_df.join_key.
    Returns (valid_child_df, list_of_violations).
    """
    # Orphan rows are rows in child_df that have NO matching key in parent_df
    # We filter out child_df rows where join_key is Null as they are not orphans, they are just empty
    orphan_df = (
        child_df.filter(F.col(join_key).isNotNull())
        .join(parent_df.select(join_key).distinct(), on=join_key, how="left_anti")
    )
    
    violations = []
    orphan_count = orphan_df.count()
    if orphan_count > 0:
        rows = orphan_df.limit(500).collect()
        for row in rows:
            violations.append({
                "rejection_id": str(uuid.uuid4()),
                "run_id": run_id,
                "run_date": datetime.now(timezone.utc).date(),
                "source_table": source_table,
                "rule_name": f"orphan_{join_key}_in_{parent_table_name}",
                "violation_reason": f"Foreign key {join_key} value '{row[join_key]}' not found in {parent_table_name}",
                "record_key": str(row[record_key_col]),
                "created_at": datetime.now(timezone.utc),
            })
            
    # Remove orphans from child_df
    valid_child_df = child_df.join(orphan_df.select(record_key_col), on=record_key_col, how="left_anti")
    return valid_child_df, violations
