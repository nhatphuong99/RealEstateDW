-- analytics/qa/invariants.sql
-- Invariants of the base views. Read-only. Expected: EVERY query returns 0 rows.

-- BLOCK A: more than one "latest" row for the same listing
SELECT listing_id FROM analytics.vw_listing_latest GROUP BY 1 HAVING COUNT(*) > 1;

-- BLOCK B: two rows share MAX(valid_from), so the choice of the latest row would be arbitrary
SELECT f.listing_id, f.valid_from, COUNT(*) AS n_rows
FROM gold.vw_fact_report AS f
JOIN (SELECT listing_id, MAX(valid_from) AS max_valid_from
      FROM gold.vw_fact_report GROUP BY listing_id) AS m
  ON m.listing_id = f.listing_id AND m.max_valid_from = f.valid_from
GROUP BY f.listing_id, f.valid_from
HAVING COUNT(*) > 1;

-- BLOCK C: consecutive versions that still have the same hash
SELECT listing_id FROM (
    SELECT listing_id, row_hash,
           LAG(row_hash) OVER (PARTITION BY listing_id ORDER BY version_no) AS prev_hash
    FROM analytics.vw_listing_versions
) AS x
WHERE row_hash = prev_hash;

-- BLOCK D: is_analysis_ready must never be NULL
SELECT listing_id FROM analytics.vw_listing_latest WHERE is_analysis_ready IS NULL;
