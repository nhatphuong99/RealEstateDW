-- ============================================================================
-- sql/maintenance/repair_scd2_history.sql
-- One-off repair of silver.listing_history (Issue #1).
--
-- The old merge mishandled late rows: older versions became is_current,
-- newer ones got valid_to < valid_from, and equal versions were stored twice.
-- This script rebuilds the versions of every listing from the stored rows.
--
-- Take a backup first: step 2 deletes rows. Safe to run twice.
-- Run sql/queries/etl_silver_to_gold.sql right after it.
-- ============================================================================

BEGIN;

-- ----------------------------------------------------------------------
-- Temp table 1: number the real versions, in time order.
-- Neighbouring rows with the same hash get the same version_no.
-- ----------------------------------------------------------------------
CREATE TEMP TABLE repair_rows ON COMMIT DROP AS
WITH flagged AS (
    SELECT
        listing_key, listing_id, valid_from, last_seen_at,
        LAG(row_hash) OVER w IS DISTINCT FROM row_hash AS is_change
    FROM silver.listing_history
    WINDOW w AS (PARTITION BY listing_id ORDER BY valid_from, listing_key)
)
SELECT
    flagged.*,
    COUNT(*) FILTER (WHERE is_change) OVER (
        PARTITION BY listing_id ORDER BY valid_from, listing_key
    ) AS version_no
FROM flagged;

-- ----------------------------------------------------------------------
-- Temp table 2: one row per version. The NEWEST row of each version is
-- kept, because it has the latest title, property type and ward.
-- ----------------------------------------------------------------------
CREATE TEMP TABLE repair_versions ON COMMIT DROP AS
WITH grouped AS (
    SELECT
        listing_id, version_no,
        (ARRAY_AGG(listing_key ORDER BY valid_from DESC, listing_key DESC))[1] AS keep_key,
        MIN(valid_from) AS valid_from
    FROM repair_rows
    GROUP BY listing_id, version_no
)
SELECT
    grouped.*,
    LEAD(valid_from) OVER (PARTITION BY listing_id ORDER BY version_no) AS valid_to
FROM grouped;

-- ----------------------------------------------------------------------
-- Temp table 3: the last time each version was really seen. The old merge
-- could write last_seen_at to the wrong version, so every known date is
-- given to the version that was active on that date.
-- ----------------------------------------------------------------------
CREATE TEMP TABLE repair_seen ON COMMIT DROP AS
SELECT v.keep_key, MAX(d.seen_at) AS last_seen_at
FROM repair_versions v
JOIN (
    SELECT listing_id, valid_from AS seen_at FROM repair_rows
    UNION ALL
    SELECT listing_id, last_seen_at FROM repair_rows
) d
    ON  d.listing_id = v.listing_id
    AND d.seen_at >= v.valid_from
    AND (v.valid_to IS NULL OR d.seen_at < v.valid_to)
GROUP BY v.keep_key;

-- ----------------------------------------------------------------------
-- Step 1: delete duplicates from Gold. The Gold load never deletes, so
-- they would stay there forever.
-- ----------------------------------------------------------------------
DELETE FROM gold.fact_listing_price f
USING repair_rows r
WHERE f.listing_key = r.listing_key
  AND NOT EXISTS (SELECT 1 FROM repair_versions v WHERE v.keep_key = r.listing_key);

-- ----------------------------------------------------------------------
-- Step 2: delete the same duplicates from Silver.
-- ----------------------------------------------------------------------
DELETE FROM silver.listing_history h
USING repair_rows r
WHERE h.listing_key = r.listing_key
  AND NOT EXISTS (SELECT 1 FROM repair_versions v WHERE v.keep_key = r.listing_key);

-- ----------------------------------------------------------------------
-- Step 3: clear wrong is_current flags first. The unique index allows only
-- one is_current row per listing at any moment.
-- ----------------------------------------------------------------------
UPDATE silver.listing_history h
SET is_current = FALSE
FROM repair_versions v
WHERE h.listing_key = v.keep_key
  AND h.is_current
  AND v.valid_to IS NOT NULL;

-- ----------------------------------------------------------------------
-- Step 4: write the correct dates and flags, only where something differs.
-- ----------------------------------------------------------------------
UPDATE silver.listing_history h
SET valid_from   = v.valid_from,
    valid_to     = v.valid_to,
    is_current   = (v.valid_to IS NULL),
    last_seen_at = s.last_seen_at
FROM repair_versions v
JOIN repair_seen s ON s.keep_key = v.keep_key
WHERE h.listing_key = v.keep_key
  AND (h.valid_from, h.valid_to, h.is_current, h.last_seen_at)
      IS DISTINCT FROM (v.valid_from, v.valid_to, v.valid_to IS NULL, s.last_seen_at);

-- ----------------------------------------------------------------------
-- Check before COMMIT: any problem raises an error and undoes everything.
-- ----------------------------------------------------------------------
DO $$
DECLARE
    bad_rows BIGINT;
BEGIN
    SELECT COUNT(*) INTO bad_rows
    FROM (
        SELECT
            valid_to, is_current, row_hash,
            LEAD(valid_from) OVER w AS next_from,
            LEAD(row_hash)   OVER w AS next_hash
        FROM silver.listing_history
        WINDOW w AS (PARTITION BY listing_id ORDER BY valid_from, listing_key)
    ) t
    WHERE valid_to IS DISTINCT FROM next_from      -- gap or overlap
       OR is_current <> (next_from IS NULL)        -- wrong current version
       OR row_hash = next_hash;                    -- duplicate version

    IF bad_rows > 0 THEN
        RAISE EXCEPTION 'Repair failed: % bad rows, nothing was changed', bad_rows;
    END IF;
END $$;

COMMIT;