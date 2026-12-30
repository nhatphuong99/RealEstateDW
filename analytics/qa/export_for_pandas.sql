-- analytics/qa/export_for_pandas.sql
-- Exports the 2 CSV files read by recompute_median.py (and recompute_q2_cell.py).
-- Read-only. Run each block in DataGrip and export the result, with a header row, into analytics/qa/_out/.

-- BLOCK A: export as latest_ready.csv
SELECT
    listing_id, deal_type, property_type_name, district_old, ward_new, area_band, price_per_m2_vnd
FROM analytics.vw_listing_latest
WHERE is_analysis_ready;

-- BLOCK B: export as median_by_group.csv (sale only, groups with n >= 30)
SELECT
    property_type_name,
    district_old,
    COUNT(*) AS n,
    percentile_cont(0.25) WITHIN GROUP (ORDER BY price_per_m2_vnd) AS p25,
    percentile_cont(0.50) WITHIN GROUP (ORDER BY price_per_m2_vnd) AS median,
    percentile_cont(0.75) WITHIN GROUP (ORDER BY price_per_m2_vnd) AS p75
FROM analytics.vw_listing_latest
WHERE is_analysis_ready
  AND deal_type = 'sale'
GROUP BY property_type_name, district_old
HAVING COUNT(*) >= 30
ORDER BY property_type_name, district_old;
