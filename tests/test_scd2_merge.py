"""
tests/test_scd2_merge.py

Tests for sql/queries/merge_scd2_listing_history.sql.
Needs the throwaway Postgres described in tests/conftest.py.
"""

from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
MERGE_SQL = (ROOT / "sql" / "queries" / "merge_scd2_listing_history.sql").read_text(encoding="utf-8")


def load_batch(conn, rows):
    """Load one batch of listing 101 and run the merge.

    rows: list of (crawl_date, price in billion VND).
    """
    with conn.cursor() as cur:
        cur.execute("TRUNCATE silver.listing_staging_batch")
        for crawl_date, price_billion in rows:
            cur.execute(
                """
                INSERT INTO silver.listing_staging_batch (
                    listing_id, listing_url, source_part, source_bronze_key,
                    crawl_date, title, listing_type, property_type,
                    posted_date, price_vnd, area_m2
                )
                VALUES (101, 'url', 'part', 'key', %s, 'title', 'type', 'house',
                        '2026-09-01', %s, 50)
                """,
                (crawl_date, int(price_billion * 1_000_000_000)),
            )
        cur.execute(MERGE_SQL)


def read_history(conn):
    """Return [(price, valid_from, valid_to, is_current), ...], oldest first."""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT (price_vnd / 1000000000)::FLOAT,
                   valid_from::DATE::TEXT,
                   valid_to::DATE::TEXT,
                   is_current
            FROM silver.listing_history
            WHERE listing_id = 101
            ORDER BY valid_from
            """
        )
        return cur.fetchall()


def test_batches_in_time_order(conn):
    # arrange: the older batch is loaded first
    load_batch(conn, [("2026-09-01", 5)])

    # act: the newer batch is loaded second
    load_batch(conn, [("2026-09-10", 4)])

    # assert
    assert read_history(conn) == [
        (5.0, "2026-09-01", "2026-09-10", False),
        (4.0, "2026-09-10", None, True),
    ]


def test_older_batch_arrives_late(conn):
    # arrange
    load_batch(conn, [("2026-09-10", 4)])

    # act
    load_batch(conn, [("2026-09-01", 5)])

    # assert
    assert read_history(conn) == [
        (5.0, "2026-09-01", "2026-09-10", False),
        (4.0, "2026-09-10", None, True),
    ]
    

def test_late_row_same_as_next_version(conn):
    # arrange
    load_batch(conn, [("2026-09-01", 5)])
    load_batch(conn, [("2026-09-05", 5)])
    load_batch(conn, [("2026-09-09", 4)])

    # act
    load_batch(conn, [("2026-09-07", 4)])

    # assert
    assert read_history(conn) == [
        (5.0, "2026-09-01", "2026-09-07", False),
        (4.0, "2026-09-07", None, True),
    ]



def test_late_batch_between_versions(conn):
    # arrange
    load_batch(conn, [("2026-09-09", 5)])
    load_batch(conn, [("2026-09-20", 5.5)])
    load_batch(conn, [("2026-10-15", 4.5)])
    load_batch(conn, [("2026-11-12", 5)])

    # act
    load_batch(conn, [("2026-09-15", 5), ("2026-09-17", 5.5)])

    # assert
    assert read_history(conn) == [
        (5.0, "2026-09-09", "2026-09-17", False),
        (5.5, "2026-09-17", "2026-10-15", False),
        (4.5, "2026-10-15", "2026-11-12", False),
        (5, "2026-11-12", None, True),
    ]