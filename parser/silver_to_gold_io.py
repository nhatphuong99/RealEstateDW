"""
parser/silver_to_gold_io.py

Component 4 (ETL Silver -> Gold) — orchestration, the only Python file for
the Gold ETL. All the logic lives in 2 SQL files:
sql/queries/etl_silver_to_gold.sql, sql/queries/validate_gold_load.sql.

No silver_to_gold_core.py: Silver and Gold live in the same Postgres, so
this transforms directly in SQL instead of pulling data out into Spark/Python.
"""

from __future__ import annotations

import logging
import time
from pathlib import Path

import psycopg2

from parser.config import get_postgres_dsn

logger = logging.getLogger(__name__)

_PROJECT_ROOT = Path(__file__).resolve().parent.parent
_ETL_SQL_PATH = _PROJECT_ROOT / "sql" / "queries" / "etl_silver_to_gold.sql"
_VALIDATE_SQL_PATH = _PROJECT_ROOT / "sql" / "queries" / "validate_gold_load.sql"


def load_gold(conn) -> None:
    """Load Gold and run the checks in one transaction."""
    etl_sql = _ETL_SQL_PATH.read_text(encoding="utf-8")
    validate_sql = _VALIDATE_SQL_PATH.read_text(encoding="utf-8")

    try:
        with conn.cursor() as cur:
            cur.execute(etl_sql)
            cur.execute(validate_sql)
            rows = cur.fetchall()

        failed_checks = [
            f"  - {check_name}: expected={expected}, actual={actual}"
            for check_name, expected, actual, passed in rows
            if not passed
        ]

        if failed_checks:
            raise RuntimeError(
                f"load_gold failed "
                f"({len(failed_checks)}/{len(rows)} checks did not pass):\n"
                + "\n".join(failed_checks)
                + "\n\nIf row_count_match is off, run "
                "sql/queries/diagnose_gold_join_loss.sql to pinpoint the exact cause."
            )

        conn.commit()
    except Exception:
        conn.rollback()
        raise


def run_gold_load() -> None:
    """Open the warehouse connection and load Gold (called by DAG 4)."""
    start = time.perf_counter()
    conn = psycopg2.connect(get_postgres_dsn())

    try:
        load_gold(conn)
        logger.info("[TIMING] run_gold_load: %.1fs", time.perf_counter() - start)
    finally:
        conn.close()