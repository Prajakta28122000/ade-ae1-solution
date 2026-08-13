-- =====================================================================
-- AE1 Task 3 — ALL OpenSearch summary exports 
-- Database: ade-ae1-task2-warehouse-db
-- =====================================================================


-- ========== 1. CROSSREF: works + citations by year and type ==============
DROP TABLE IF EXISTS crossref_summary_export;

CREATE TABLE crossref_summary_export
WITH (format = 'PARQUET',
      external_location = 's3://ade-ae1-task1-data-lake/processed/crossref_summary/') AS
SELECT
    d.year                                  AS year,
    t.type                                  AS type,
    COUNT(*)                                AS works,
    ROUND(AVG(f.is_referenced_by_count), 2) AS avg_citations,
    ROUND(AVG(f.reference_count), 2)        AS avg_references,
    ROUND(AVG(f.author_count), 2)           AS avg_authors
FROM fact_works f
JOIN dim_date d ON f.date_key = d.date_key
JOIN dim_type t ON f.type = t.type
WHERE d.year IS NOT NULL
GROUP BY d.year, t.type;


-- ========== 2. COLLISIONS: count by year and area ========================
DROP TABLE IF EXISTS collisions_summary_export;

CREATE TABLE collisions_summary_export
WITH (format = 'PARQUET',
      external_location = 's3://ade-ae1-task1-data-lake/processed/collisions_summary/') AS
SELECT
    d.year                       AS year,
    a.area_name                  AS area_name,
    SUM(f.collision_count)       AS collisions,
    ROUND(AVG(f.victim_age), 1)  AS avg_victim_age
FROM fact_collisions f
JOIN dim_date d ON f.date_key = d.date_key
JOIN dim_area a ON f.area_key = a.area_key
GROUP BY d.year, a.area_name;


-- ========== 3. COLLISIONS: temporal — count by hour of day ===============
DROP TABLE IF EXISTS collisions_by_hour_export;

CREATE TABLE collisions_by_hour_export
WITH (format = 'PARQUET',
      external_location = 's3://ade-ae1-task1-data-lake/processed/collisions_by_hour/') AS
SELECT
    CAST(split_part(c.time_occurred, ':', 1) AS integer) AS hour_of_day,
    COUNT(*)                                             AS collisions
FROM "ade-ae1-task1-data-lake-db".cleaned_batchcollisions c
WHERE c.time_occurred IS NOT NULL
GROUP BY CAST(split_part(c.time_occurred, ':', 1) AS integer);


-- ========== 4. COLLISIONS: demographic — by victim sex and age band ======
DROP TABLE IF EXISTS collisions_by_demographic_export;

CREATE TABLE collisions_by_demographic_export
WITH (format = 'PARQUET',
      external_location = 's3://ade-ae1-task1-data-lake/processed/collisions_by_demographic/') AS
SELECT
    victim_sex,
    CASE
        WHEN victim_age < 18 THEN '00-17'
        WHEN victim_age < 30 THEN '18-29'
        WHEN victim_age < 45 THEN '30-44'
        WHEN victim_age < 65 THEN '45-64'
        ELSE '65+'
    END          AS age_band,
    COUNT(*)     AS collisions
FROM "ade-ae1-task1-data-lake-db".cleaned_batchcollisions
WHERE victim_sex IS NOT NULL AND victim_age IS NOT NULL
GROUP BY victim_sex,
    CASE
        WHEN victim_age < 18 THEN '00-17'
        WHEN victim_age < 30 THEN '18-29'
        WHEN victim_age < 45 THEN '30-44'
        WHEN victim_age < 65 THEN '45-64'
        ELSE '65+'
    END;


-- ========== 5. COLLISIONS: spatial — count + centroid per area ===========
DROP TABLE IF EXISTS collisions_spatial_export;

CREATE TABLE collisions_spatial_export
WITH (format = 'PARQUET',
      external_location = 's3://ade-ae1-task1-data-lake/processed/collisions_spatial/') AS
SELECT
    area_name,
    COUNT(*)                 AS collisions,
    ROUND(AVG(latitude), 4)  AS centroid_lat,
    ROUND(AVG(longitude), 4) AS centroid_lon
FROM "ade-ae1-task1-data-lake-db".cleaned_batchcollisions
WHERE latitude IS NOT NULL AND longitude IS NOT NULL
GROUP BY area_name;