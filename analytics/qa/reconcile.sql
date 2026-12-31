-- analytics/qa/reconcile.sql
-- Reconciles the views with Gold and Silver. Read-only. Run one block at a time in DataGrip.
-- Compare the results with docs/metrics.md sections 5.1 and 5.2.
-- Only QA reads silver.listing_history; the analytics views do not depend on Silver.

-- BLOCK A: row and listing counts. Expected: latest_rows = gold_listings
SELECT
    (SELECT COUNT(*) FROM gold.vw_fact_report) AS gold_rows,
    (SELECT COUNT(DISTINCT listing_id) FROM gold.vw_fact_report) AS gold_listings,
    (SELECT COUNT(*) FROM analytics.vw_listing_latest) AS latest_rows,
    (SELECT COUNT(*) FROM analytics.vw_listing_versions) AS version_rows;

-- BLOCK B: CASE coverage. Expected: no NULL deal_type and all 3 region groups present
-- (everything in hcm_old means ILIKE did not match the province names: check Unicode NFC/NFD)
SELECT deal_type, region_group, COUNT(*) AS n_listings
FROM analytics.vw_listing_latest
GROUP BY 1, 2
ORDER BY 1, 2;

-- BLOCK C: Gold rows removed as duplicate-hash versions, by source
SELECT f.source_name, COUNT(*) AS rows_removed, COUNT(DISTINCT f.listing_id) AS listings_affected
FROM gold.vw_fact_report AS f
LEFT JOIN analytics.vw_listing_versions AS v ON v.listing_key = f.listing_key
WHERE v.listing_key IS NULL
GROUP BY 1
ORDER BY 2 DESC;

-- BLOCK D: effect of the inverted SCD2 merge: latest version not marked is_current, and valid_to < valid_from
-- Expected since the 2026-12-31 repair: 0 and 0 (4,850 and 4,850 before it)
SELECT
    (SELECT COUNT(*)
     FROM analytics.vw_listing_latest AS l
     JOIN gold.vw_fact_report AS g ON g.listing_key = l.listing_key
     WHERE NOT g.is_current) AS latest_not_current,
    (SELECT COUNT(*) FROM gold.vw_fact_report WHERE valid_to < valid_from) AS rows_valid_to_lt_from;

-- BLOCK E: rules R1-R7 recounted from the raw conditions, independent of the flag columns
SELECT
    COUNT(*) FILTER (WHERE deal_type = 'sale' AND price_per_m2_vnd < 1000000) AS r1_sale_lt_1m,
    COUNT(*) FILTER (WHERE deal_type = 'sale'
                       AND price_per_m2_vnd >= 1000000 AND price_per_m2_vnd < 10000000) AS r2_sale_1m_10m,
    COUNT(*) FILTER (WHERE deal_type = 'sale' AND price_per_m2_vnd >= 1000000000) AS r3_ultra_prime,
    COUNT(*) FILTER (WHERE deal_type = 'rent' AND price_per_m2_vnd >= 10000000) AS r4_rent_ge_10m,
    COUNT(*) FILTER (WHERE deal_type = 'rent' AND price_vnd >= 1000000000) AS r5_commercial,
    COUNT(*) FILTER (WHERE deal_type = 'rent' AND price_per_m2_vnd < 10000) AS r6_rent_lt_10k,
    COUNT(*) FILTER (WHERE length_m > 0 AND width_m > 0 AND length_m * width_m >= 20
                       AND ((area_m2 / (length_m * width_m) >= 8 AND area_m2 / (length_m * width_m) < 12)
                         OR (area_m2 / (length_m * width_m) >= 80 AND area_m2 / (length_m * width_m) < 120))) AS r7_area_suspect
FROM analytics.vw_listing_latest
WHERE is_usable;

-- BLOCK F: flag columns of the view. Expected: the first 3 match r3, r5 and r7 of block E
SELECT
    COUNT(*) FILTER (WHERE is_ultra_prime) AS flag_ultra_prime,
    COUNT(*) FILTER (WHERE is_commercial_building) AS flag_commercial,
    COUNT(*) FILTER (WHERE area_suspect) AS flag_area_suspect,
    COUNT(*) AS usable,
    COUNT(*) FILTER (WHERE is_analysis_ready) AS analysis_ready
FROM analytics.vw_listing_latest
WHERE is_usable;

-- BLOCK G: row_hash recomputed in the view vs Silver. Expected: mismatches = 0
SELECT COUNT(*) AS rows_compared,
       COUNT(*) FILTER (WHERE v.row_hash <> s.row_hash) AS mismatches
FROM analytics.vw_listing_versions AS v
JOIN silver.listing_history AS s ON s.listing_key = v.listing_key;
