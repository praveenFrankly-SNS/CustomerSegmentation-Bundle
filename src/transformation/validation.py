from typing import Dict, List, Tuple
from pyspark.sql import DataFrame, SparkSession
from src.transformation.referential_validation import validate_foreign_key
from src.transformation.quality import write_violations_to_quarantine

def run_cross_table_validation(
    spark: SparkSession,
    tables: Dict[str, DataFrame],
    catalog: str,
    ops_schema: str,
    run_id: str
) -> Dict[str, DataFrame]:
    """
    Performs referential integrity checks across Silver tables.
    Orphaned records are logged, quarantined, and removed from the active sets.
    """
    violations = []
    validated_tables = tables.copy()
    
    # 1. Orders -> Customers integrity check
    if "orders" in validated_tables and "customers" in validated_tables:
        valid_orders, v_cust = validate_foreign_key(
            child_df=validated_tables["orders"],
            parent_df=validated_tables["customers"],
            join_key="customer_id",
            source_table="orders",
            parent_table_name="customers",
            run_id=run_id,
            record_key_col="order_id"
        )
        violations.extend(v_cust)
        validated_tables["orders"] = valid_orders

    # 2. Order Items -> Orders integrity check
    if "order_items" in validated_tables and "orders" in validated_tables:
        valid_items, v_ord = validate_foreign_key(
            child_df=validated_tables["order_items"],
            parent_df=validated_tables["orders"],
            join_key="order_id",
            source_table="order_items",
            parent_table_name="orders",
            run_id=run_id,
            record_key_col="order_item_id"
        )
        violations.extend(v_ord)
        validated_tables["order_items"] = valid_items

    # 3. Order Items -> Products integrity check
    if "order_items" in validated_tables and "products" in validated_tables:
        valid_items, v_prod = validate_foreign_key(
            child_df=validated_tables["order_items"],
            parent_df=validated_tables["products"],
            join_key="product_id",
            source_table="order_items",
            parent_table_name="products",
            run_id=run_id,
            record_key_col="order_item_id"
        )
        violations.extend(v_prod)
        validated_tables["order_items"] = valid_items

    # Write any referential check violations to quarantine
    if violations:
        write_violations_to_quarantine(spark, violations, catalog, ops_schema)
        
    return validated_tables
