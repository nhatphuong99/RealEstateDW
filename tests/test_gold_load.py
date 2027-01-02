"""
tests/test_gold_load.py

Tests for load_gold() in parser/silver_to_gold_io.py.
Needs the throwaway Postgres described in tests/conftest.py.
"""

import pytest
from parser.silver_to_gold_io import load_gold


def add_listing(conn, listing_id, area_m2,
                valid_from="2026-09-01", valid_to=None, is_current=True):
    """Insert one version of a listing (5 billion VND) into Silver."""
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO silver.listing_history (
                listing_id, listing_url, source_part, source_bronze_key,
                valid_from, valid_to, is_current,
                last_seen_at, title, listing_type, property_type,
                posted_date, price_vnd, area_m2
            )
            VALUES (%s, 'url', 'part', 'bronze/web/test',
                    %s, %s, %s,
                    '2026-09-01', 'title', 'type', 'house',
                    '2026-09-01', 5000000000, %s)
            """,
            (listing_id, valid_from, valid_to, is_current, area_m2),
        )


def read_gold_ids(conn):
    """Return the listing ids in Gold, smallest first."""
    with conn.cursor() as cur:
        cur.execute("SELECT listing_id FROM gold.fact_listing_price ORDER BY listing_id")
        return [row[0] for row in cur.fetchall()]


def test_good_data_is_loaded(conn, load_conn):
    # arrange: one valid listing, 50 m2
    add_listing(conn, 101, 50)

    # act
    load_gold(load_conn)

    # assert
    assert read_gold_ids(conn) == [101]


def test_bad_row_keeps_previous_gold(conn, load_conn):
    # arrange: Gold already holds a valid listing
    add_listing(conn, 101, 50)
    load_gold(load_conn)

    # arrange: a new listing with an impossible area (1 m2, not flagged)
    add_listing(conn, 102, 1)

    # act: the load must fail on the area check
    with pytest.raises(RuntimeError, match="area_within_sanitized_bounds"):
        load_gold(load_conn)

    # assert: Gold is unchanged
    assert read_gold_ids(conn) == [101]


def test_reversed_dates_are_blocked(conn, load_conn):
    # arrange: the older version is wrongly marked as current
    add_listing(conn, 101, 50, valid_from="2026-09-01")
    add_listing(conn, 101, 50, valid_from="2026-09-10",
                valid_to="2026-09-01", is_current=False)

    # act
    with pytest.raises(RuntimeError, match="version_dates_continuous"):
        load_gold(load_conn)

    # assert
    assert read_gold_ids(conn) == []


def test_valid_history_is_loaded(conn, load_conn):
    # arrange: two continuous versions of one listing
    add_listing(conn, 101, 50, valid_from="2026-09-01",
                valid_to="2026-09-10", is_current=False)
    add_listing(conn, 101, 50, valid_from="2026-09-10")

    # act
    load_gold(load_conn)

    # assert
    assert read_gold_ids(conn) == [101, 101]