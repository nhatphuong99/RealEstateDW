"""
tests/conftest.py

Shared fixture: a connection to a throwaway Postgres on port 5434.
The real warehouse runs on 5433 and must never be used here,
because every test empties the Silver tables.
"""

from pathlib import Path

import psycopg2
import pytest

ROOT = Path(__file__).resolve().parent.parent
TEST_DSN = "host=localhost port=5434 dbname=real_estate_dw user=postgres password=test"


@pytest.fixture
def conn():
    connection = psycopg2.connect(TEST_DSN)
    # The merge file has its own BEGIN/COMMIT, so psycopg2 must not open one.
    connection.autocommit = True
    with connection.cursor() as cur:
        cur.execute((ROOT / "sql" / "schema_full.sql").read_text(encoding="utf-8"))
        cur.execute("TRUNCATE silver.listing_history, silver.listing_staging_batch, gold.fact_listing_price")
    yield connection
    connection.close()


@pytest.fixture
def load_conn(conn):
    """Second connection without autocommit, passed to load_gold()."""
    connection = psycopg2.connect(TEST_DSN)
    yield connection
    connection.close()