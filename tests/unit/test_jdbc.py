# =====================================================================
# Customer Segmentation — Tests: test_jdbc.py
# =====================================================================
# Unit test for checking ingestion/database helper properties and resolution.
# =====================================================================

import os
import pytest
from src.ingestion.database import resolve_db_credentials

def test_resolve_db_credentials_fallback():
    """Verifies that resolve_db_credentials falls back to env or local defaults safely."""
    # Set mock environment variables
    os.environ["DB_HOST"] = "test-host"
    os.environ["DB_PORT"] = "1234"
    os.environ["DB_NAME"] = "test-db"
    os.environ["DB_USER"] = "test-user"
    os.environ["DB_PASSWORD"] = "test-pass"

    try:
        host, port, dbname, user, password = resolve_db_credentials(
            secret_scope="retail-db-scope",
            dbutils=None  # Passing None triggers fallback
        )
        
        assert host == "test-host"
        assert port == "1234"
        assert dbname == "test-db"
        assert user == "test-user"
        assert password == "test-pass"
    finally:
        # Clean up env
        del os.environ["DB_HOST"]
        del os.environ["DB_PORT"]
        del os.environ["DB_NAME"]
        del os.environ["DB_USER"]
        del os.environ["DB_PASSWORD"]
