"""
tests/test_gold_load.py

Tests for load_gold() in parser/silver_to_gold_io.py.
Needs the throwaway Postgres described in tests/conftest.py.
"""

import pytest
from parser.silver_to_gold_io import load_gold


def add_listing(conn, listing_id, area_m2,
                valid_from="2026-09-01", valid_to=None, is_current=True,
                price_vnd=5_000_000_000, price_is_outlier=False):
    """Insert one version of a listing into Silver (5 billion VND by default)."""
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO silver.listing_history (
                listing_id, listing_url, source_part, source_bronze_key,
                valid_from, valid_to, is_current,
                last_seen_at, title, listing_type, property_type,
                posted_date, price_vnd, price_is_outlier, area_m2
            )
            VALUES (%s, 'url', 'part', 'bronze/web/test',
                    %s, %s, %s,
                    '2026-09-01', 'title', 'type', 'house',
                    '2026-09-01', %s, %s, %s)
            """,
            (listing_id, valid_from, valid_to, is_current,
             price_vnd, price_is_outlier, area_m2),
        )


def delete_from_silver(conn, listing_id):
    """Delete a listing from Silver; Gold keeps its old rows."""
    with conn.cursor() as cur:
        cur.execute(
            "DELETE FROM silver.listing_history WHERE listing_id = %s",
            (listing_id,),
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


def test_leftover_gold_row_is_blocked(conn, load_conn):
    # arrange: Gold holds a listing that no longer exists in Silver
    add_listing(conn, 101, 50)
    add_listing(conn, 102, 60)
    load_gold(load_conn)
    delete_from_silver(conn, 102)

    # act
    with pytest.raises(RuntimeError, match="row_count_match"):
        load_gold(load_conn)

    # assert
    assert read_gold_ids(conn) == [101, 102]


def test_two_current_versions_are_blocked(conn, load_conn):
    # arrange: the same listing comes back with a new listing_key
    add_listing(conn, 101, 50)
    load_gold(load_conn)
    delete_from_silver(conn, 101)
    add_listing(conn, 101, 50)

    # act
    with pytest.raises(RuntimeError, match="is_current_unique_per_listing"):
        load_gold(load_conn)

    # assert
    assert read_gold_ids(conn) == [101]


def test_unflagged_extreme_price_is_blocked(conn, load_conn):
    # arrange: 8 billion VND per m2, not flagged
    add_listing(conn, 101, 10, price_vnd=80_000_000_000)

    # act
    with pytest.raises(RuntimeError, match="price_per_m2_extreme_all_flagged"):
        load_gold(load_conn)

    # assert
    assert read_gold_ids(conn) == []


def test_flagged_extreme_price_is_loaded(conn, load_conn):
    # arrange: same price, but flagged as an outlier
    add_listing(conn, 101, 10, price_vnd=80_000_000_000, price_is_outlier=True)

    # act
    load_gold(load_conn)

    # assert
    assert read_gold_ids(conn) == [101]