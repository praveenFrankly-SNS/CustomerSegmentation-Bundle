# =====================================================================
# Customer Segmentation — Shared: Constants
# =====================================================================
# Standard constants for schemas and system delta tables.
# =====================================================================

# Medallion Schema Names
BRONZE = "bronze"
SILVER = "silver"
GOLD = "gold"
OPERATIONS = "operations"

# System Log Tables (under OPERATIONS schema)
EXECUTION_LOG = "pipeline_execution_log"
REJECTED_RECORDS = "rejected_records"
FEATURE_METRICS = "feature_metrics"
FEATURE_DRIFT_LOG = "feature_drift_log"
