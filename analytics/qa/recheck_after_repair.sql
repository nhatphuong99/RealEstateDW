-- analytics/qa/recheck_after_repair.sql
-- Recheck of the analytics layer after the 2026-12-31 SCD2 repair. Read-only.
-- Compares the current numbers with docs/metrics.md section 5.
-- Expected: every row has ok = t. Valid until the next pipeline run adds data.

WITH latest AS MATERIALIZED (
    SELECT * FROM analytics.vw_listing_latest
),
versions AS MATERIALIZED (
    SELECT * FROM analytics.vw_listing_versions
),
gold AS MATERIALIZED (
    SELECT listing_key, listing_id, valid_from, valid_to, is_current
    FROM gold.vw_fact_report
),
hash_pairs AS (
    SELECT row_hash,
           LAG(row_hash) OVER (PARTITION BY listing_id ORDER BY version_no) AS prev_hash
    FROM versions
),
rules AS (
    -- Raw conditions, independent of the flag columns
    SELECT
        COUNT(*) AS usable,
        COUNT(*) FILTER (WHERE is_analysis_ready) AS analysis_ready,
        COUNT(*) FILTER (WHERE deal_type = 'sale' AND price_per_m2_vnd < 1000000) AS r1,
        COUNT(*) FILTER (WHERE deal_type = 'sale' AND price_per_m2_vnd >= 1000000
                           AND price_per_m2_vnd < 10000000) AS r2,
        COUNT(*) FILTER (WHERE deal_type = 'sale' AND price_per_m2_vnd >= 1000000000) AS r3,
        COUNT(*) FILTER (WHERE deal_type = 'rent' AND price_per_m2_vnd >= 10000000) AS r4,
        COUNT(*) FILTER (WHERE deal_type = 'rent' AND price_vnd >= 1000000000) AS r5,
        COUNT(*) FILTER (WHERE deal_type = 'rent' AND price_per_m2_vnd < 10000) AS r6,
        COUNT(*) FILTER (WHERE (area_ratio >= 8 AND area_ratio < 12)
                            OR (area_ratio >= 80 AND area_ratio < 120)) AS r7
    FROM latest
    WHERE is_usable
),
pairs AS (
    SELECT
        COUNT(*) AS n,
        COUNT(*) FILTER (WHERE price_vnd <> prev_price_vnd) AS price_changes,
        COUNT(*) FILTER (WHERE price_vnd < prev_price_vnd) AS price_drops
    FROM versions
    WHERE prev_source_name = 'dataset' AND source_name = 'web'
      AND price_vnd > 0 AND prev_price_vnd > 0
),
crawl AS (
    SELECT
        COUNT(*) FILTER (WHERE is_missing_day) AS missing_days,
        COUNT(*) FILTER (WHERE is_partial_day) AS partial_days
    FROM analytics.vw_crawl_coverage
),
web_versions AS (
    -- Same join as Q6 CARD 5
    SELECT COUNT(*) AS n
    FROM versions AS v
    JOIN analytics.vw_crawl_coverage AS c
      ON c.crawl_date = (v.valid_from AT TIME ZONE 'Asia/Ho_Chi_Minh')::DATE
    WHERE v.source_name = 'web'
),
results (ord, item, expected, actual) AS (
    SELECT 1, 'gold rows', 247068::BIGINT, (SELECT COUNT(*) FROM gold)
    UNION ALL SELECT 2, 'gold listings', 245000, (SELECT COUNT(DISTINCT listing_id) FROM gold)
    UNION ALL SELECT 3, 'vw_listing_latest rows', 245000, (SELECT COUNT(*) FROM latest)
    UNION ALL SELECT 4, 'vw_listing_versions rows', 247068, (SELECT COUNT(*) FROM versions)
    UNION ALL SELECT 5, 'duplicate-hash versions in Gold (Q6 CARD 3)', 0,
        (SELECT COUNT(*) FROM gold) - (SELECT COUNT(*) FROM versions)
    UNION ALL SELECT 6, 'latest version not is_current', 0,
        (SELECT COUNT(*) FROM latest WHERE NOT is_current)
    UNION ALL SELECT 7, 'rows with valid_to < valid_from', 0,
        (SELECT COUNT(*) FROM gold WHERE valid_to < valid_from)
    UNION ALL SELECT 8, 'listings with two rows at the latest valid_from', 0,
        (SELECT COUNT(*) FROM (
            SELECT g.listing_id
            FROM gold AS g
            JOIN latest AS l ON l.listing_id = g.listing_id AND l.valid_from = g.valid_from
            GROUP BY g.listing_id
            HAVING COUNT(*) > 1
        ) AS ties)
    UNION ALL SELECT 9, 'consecutive versions with the same hash', 0,
        (SELECT COUNT(*) FROM hash_pairs WHERE row_hash = prev_hash)
    UNION ALL SELECT 10, 'is_analysis_ready is NULL', 0,
        (SELECT COUNT(*) FROM latest WHERE is_analysis_ready IS NULL)
    UNION ALL SELECT 11, 'row_hash differs from Silver', 0,
        (SELECT COUNT(*) FROM versions AS v
         JOIN silver.listing_history AS s ON s.listing_key = v.listing_key
         WHERE v.row_hash <> s.row_hash)
    UNION ALL SELECT 12, 'usable listings', 244760, (SELECT usable FROM rules)
    UNION ALL SELECT 13, 'analysis-ready listings', 244353, (SELECT analysis_ready FROM rules)
    UNION ALL SELECT 14, 'R1', 31, (SELECT r1 FROM rules)
    UNION ALL SELECT 15, 'R2', 2234, (SELECT r2 FROM rules)
    UNION ALL SELECT 16, 'R3', 1575, (SELECT r3 FROM rules)
    UNION ALL SELECT 17, 'R4', 12, (SELECT r4 FROM rules)
    UNION ALL SELECT 18, 'R5', 104, (SELECT r5 FROM rules)
    UNION ALL SELECT 19, 'R6', 4, (SELECT r6 FROM rules)
    UNION ALL SELECT 20, 'R7', 282, (SELECT r7 FROM rules)
    UNION ALL SELECT 21, 'dataset -> web pairs (Q5)', 2068, (SELECT n FROM pairs)
    UNION ALL SELECT 22, 'price changes (Q5)', 996, (SELECT price_changes FROM pairs)
    UNION ALL SELECT 23, 'price drops (Q5)', 842, (SELECT price_drops FROM pairs)
    UNION ALL SELECT 24, 'new web versions (Q6 CARD 5)', 13743, (SELECT n FROM web_versions)
    UNION ALL SELECT 25, 'days with no run (Q6)', 17, (SELECT missing_days FROM crawl)
    UNION ALL SELECT 26, 'days with partial runs (Q6)', 12, (SELECT partial_days FROM crawl)
)
SELECT item, expected, actual, actual = expected AS ok
FROM results
ORDER BY ord;
