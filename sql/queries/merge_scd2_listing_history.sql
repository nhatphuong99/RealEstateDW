-- ============================================================================
-- sql/queries/merge_scd2_listing_history.sql
-- SCD Type 2 merge: silver.listing_staging_batch -> silver.listing_history.
-- Runs after every Spark ETL (Bronze->Silver) writes a batch into staging.
--
-- Versions are rebuilt over the FULL history of every listing in the batch,
-- not only over the batch rows. A late, older row therefore lands in its
-- right place and never replaces a newer current version.
--
-- Rows are never deleted: the Gold load only upserts, so a deleted Silver
-- row would stay in the fact table forever.
--
-- Known limit: Silver stores changes, not every observation. If A is seen
-- twice and a different B arrives late between them, the second A is not
-- restored as its own version (last_seen_at > valid_to shows this case).
-- ============================================================================

BEGIN;

-- ----------------------------------------------------------------------
-- Temp table 1: old and new rows on one timeline, with a version number.
-- A temp table because both write steps need the same result.
-- ----------------------------------------------------------------------
DROP TABLE IF EXISTS scd2_ordered;

CREATE TEMP TABLE scd2_ordered AS
WITH combined AS (
    SELECT
        NULL::BIGINT AS listing_key,   -- not in Silver yet
        'staging'::TEXT AS origin,
        listing_id, crawl_date, crawl_date AS seen_at, row_hash,
        listing_url, source_part, source_bronze_key,
        title, listing_type, property_type, posted_date,
        price_vnd, price_raw, price_is_negotiable, price_is_outlier,
        area_m2, area_raw, area_is_undetermined, area_is_outlier,
        length_m, width_m, street_width_m, floors, bedrooms,
        orientation, legal_status,
        has_dining_room, has_kitchen, has_rooftop, has_car_parking, owner_direct,
        is_expired, has_warning,
        address_street_new, address_ward_new, address_province_new,
        address_old_raw, address_ward_old, address_district_old, address_province_old
    FROM silver.listing_staging_batch

    UNION ALL

    SELECT
        listing_key,
        'anchor'::TEXT AS origin,
        listing_id, valid_from AS crawl_date, last_seen_at AS seen_at, row_hash,
        listing_url, source_part, source_bronze_key,
        title, listing_type, property_type, posted_date,
        price_vnd, price_raw, price_is_negotiable, price_is_outlier,
        area_m2, area_raw, area_is_undetermined, area_is_outlier,
        length_m, width_m, street_width_m, floors, bedrooms,
        orientation, legal_status,
        has_dining_room, has_kitchen, has_rooftop, has_car_parking, owner_direct,
        is_expired, has_warning,
        address_street_new, address_ward_new, address_province_new,
        address_old_raw, address_ward_old, address_district_old, address_province_old
    FROM silver.listing_history
    WHERE listing_id IN (SELECT listing_id FROM silver.listing_staging_batch)
),
flagged AS (
    SELECT
        combined.*,
        LAG(row_hash) OVER (
            PARTITION BY listing_id
            ORDER BY crawl_date, origin   -- on a tie, 'anchor' sorts before 'staging'
        ) IS DISTINCT FROM row_hash AS is_change
    FROM combined
)
SELECT
    flagged.*,
    COUNT(*) FILTER (WHERE is_change) OVER (
        PARTITION BY listing_id
        ORDER BY crawl_date, origin
    ) AS version_no
FROM flagged;

-- ----------------------------------------------------------------------
-- Temp table 2: one row per version.
-- listing_key is NULL when the version has no row in Silver yet.
-- ----------------------------------------------------------------------
DROP TABLE IF EXISTS scd2_versions;

CREATE TEMP TABLE scd2_versions AS
WITH grouped AS (
    SELECT
        listing_id,
        version_no,
        MAX(listing_key) AS listing_key,
        MIN(crawl_date)  AS valid_from,
        MAX(seen_at)     AS last_seen_at
    FROM scd2_ordered
    GROUP BY listing_id, version_no
)
SELECT
    grouped.*,
    LEAD(valid_from) OVER (PARTITION BY listing_id ORDER BY version_no) AS valid_to
FROM grouped;

-- ----------------------------------------------------------------------
-- Step 1: update versions that already have a row. Must run before step 2:
-- the unique index allows only one is_current row per listing_id.
-- ----------------------------------------------------------------------
UPDATE silver.listing_history h
SET valid_from   = v.valid_from,
    valid_to     = v.valid_to,
    is_current   = (v.valid_to IS NULL),
    last_seen_at = v.last_seen_at
FROM scd2_versions v
WHERE h.listing_key = v.listing_key;

-- ----------------------------------------------------------------------
-- Step 2: insert versions that have no row yet, using the row that opened
-- the version. row_hash is a generated column, so it is not inserted.
-- ----------------------------------------------------------------------
INSERT INTO silver.listing_history (
    listing_id, valid_from, valid_to, is_current, last_seen_at,
    listing_url, source_part, source_bronze_key,
    title, listing_type, property_type, posted_date,
    price_vnd, price_raw, price_is_negotiable, price_is_outlier,
    area_m2, area_raw, area_is_undetermined, area_is_outlier,
    length_m, width_m, street_width_m, floors, bedrooms,
    orientation, legal_status,
    has_dining_room, has_kitchen, has_rooftop, has_car_parking, owner_direct,
    is_expired, has_warning,
    address_street_new, address_ward_new, address_province_new,
    address_old_raw, address_ward_old, address_district_old, address_province_old
)
SELECT
    v.listing_id, v.valid_from, v.valid_to, (v.valid_to IS NULL), v.last_seen_at,
    o.listing_url, o.source_part, o.source_bronze_key,
    o.title, o.listing_type, o.property_type, o.posted_date,
    o.price_vnd, o.price_raw, o.price_is_negotiable, o.price_is_outlier,
    o.area_m2, o.area_raw, o.area_is_undetermined, o.area_is_outlier,
    o.length_m, o.width_m, o.street_width_m, o.floors, o.bedrooms,
    o.orientation, o.legal_status,
    o.has_dining_room, o.has_kitchen, o.has_rooftop, o.has_car_parking, o.owner_direct,
    o.is_expired, o.has_warning,
    o.address_street_new, o.address_ward_new, o.address_province_new,
    o.address_old_raw, o.address_ward_old, o.address_district_old, o.address_province_old
FROM scd2_versions v
JOIN scd2_ordered o
    ON  o.listing_id = v.listing_id
    AND o.version_no = v.version_no
    AND o.is_change
WHERE v.listing_key IS NULL;

COMMIT;