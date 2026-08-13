-- =====================================================================
-- AE1 Task 2 — Star-schema data warehouse build (CTAS)
-- Target database: ade-ae1-task2-warehouse-db
-- Source tables : cleaned_batchcollisions, cleaned_streamingcrossref
-- =====================================================================


-- ========== SHARED DATE DIMENSION ==========================================
-- Built from the union of both datasets' dates so one dim_date serves both stars.

DROP TABLE IF EXISTS dim_date;

CREATE TABLE dim_date
WITH (format = 'PARQUET', parquet_compression = 'SNAPPY',
      external_location = 's3://ade-ae1-task1-data-lake/warehouse/dim_date/') AS
WITH all_dates AS (
    SELECT date_occurred AS full_date
    FROM "ade-ae1-task1-data-lake-db".cleaned_batchcollisions
    WHERE date_occurred IS NOT NULL
    UNION
    SELECT published_date AS full_date
    FROM "ade-ae1-task1-data-lake-db".cleaned_streamingcrossref
    WHERE published_date IS NOT NULL
)
SELECT
    CAST(date_format(full_date, '%Y%m%d') AS integer) AS date_key,
    full_date,
    year(full_date)                                   AS year,
    quarter(full_date)                                AS quarter,
    month(full_date)                                  AS month,
    date_format(full_date, '%M')                      AS month_name,
    date_format(full_date, '%W')                      AS day_of_week
FROM (SELECT DISTINCT full_date FROM all_dates);


-- ========== COLLISIONS STAR ================================================

-- dim_area: one row per area, surrogate area_key
DROP TABLE IF EXISTS dim_area;

CREATE TABLE dim_area
WITH (format = 'PARQUET', parquet_compression = 'SNAPPY',
      external_location = 's3://ade-ae1-task1-data-lake/warehouse/dim_area/') AS
SELECT
    row_number() OVER (ORDER BY area_name) AS area_key,
    area_name,
    area_id
FROM (
    SELECT DISTINCT area_name, area_id
    FROM "ade-ae1-task1-data-lake-db".cleaned_batchcollisions
    WHERE area_name IS NOT NULL
);

-- dim_victim: distinct demographic combos, surrogate victim_key
DROP TABLE IF EXISTS dim_victim;

CREATE TABLE dim_victim
WITH (format = 'PARQUET', parquet_compression = 'SNAPPY',
      external_location = 's3://ade-ae1-task1-data-lake/warehouse/dim_victim/') AS
SELECT
    row_number() OVER (ORDER BY victim_sex, victim_descent) AS victim_key,
    victim_sex,
    victim_descent
FROM (
    SELECT DISTINCT
        COALESCE(victim_sex, 'UNKNOWN')     AS victim_sex,
        COALESCE(victim_descent, 'UNKNOWN') AS victim_descent
    FROM "ade-ae1-task1-data-lake-db".cleaned_batchcollisions
);

-- fact_collisions: grain = one collision. Partitioned by year.
DROP TABLE IF EXISTS fact_collisions;

CREATE TABLE fact_collisions
WITH (format = 'PARQUET', parquet_compression = 'SNAPPY',
      partitioned_by = ARRAY['year'],
      external_location = 's3://ade-ae1-task1-data-lake/warehouse/fact_collisions/') AS
SELECT
    c.dr_number,
    d.date_key,
    a.area_key,
    v.victim_key,
    c.victim_age,
    c.latitude,
    c.longitude,
    1                    AS collision_count,   -- additive measure for roll-ups
    c.year                                      -- partition column LAST
FROM "ade-ae1-task1-data-lake-db".cleaned_batchcollisions c
LEFT JOIN dim_date d
       ON CAST(date_format(c.date_occurred, '%Y%m%d') AS integer) = d.date_key
LEFT JOIN dim_area a
       ON c.area_name = a.area_name
LEFT JOIN dim_victim v
       ON COALESCE(c.victim_sex, 'UNKNOWN') = v.victim_sex
      AND COALESCE(c.victim_descent, 'UNKNOWN') = v.victim_descent
WHERE c.date_occurred IS NOT NULL;


-- ========== CROSSREF STAR ==================================================

-- dim_publisher: one row per publisher, surrogate publisher_key
DROP TABLE IF EXISTS dim_publisher;

CREATE TABLE dim_publisher
WITH (format = 'PARQUET', parquet_compression = 'SNAPPY',
      external_location = 's3://ade-ae1-task1-data-lake/warehouse/dim_publisher/') AS
SELECT
    row_number() OVER (ORDER BY publisher) AS publisher_key,
    publisher,
    publisher_location
FROM (
    SELECT DISTINCT
        COALESCE(publisher, 'UNKNOWN') AS publisher,
        publisher_location
    FROM "ade-ae1-task1-data-lake-db".cleaned_streamingcrossref
);

-- dim_type: one row per work type, surrogate type_key
DROP TABLE IF EXISTS dim_type;

CREATE TABLE dim_type
WITH (format = 'PARQUET', parquet_compression = 'SNAPPY',
      external_location = 's3://ade-ae1-task1-data-lake/warehouse/dim_type/') AS
SELECT
    row_number() OVER (ORDER BY type) AS type_key,
    type
FROM (
    SELECT DISTINCT COALESCE(type, 'unknown') AS type
    FROM "ade-ae1-task1-data-lake-db".cleaned_streamingcrossref
);

-- fact_works: grain = one DOI. Partitioned by work type.
DROP TABLE IF EXISTS fact_works;

CREATE TABLE fact_works
WITH (format = 'PARQUET', parquet_compression = 'SNAPPY',
      partitioned_by = ARRAY['type'],
      external_location = 's3://ade-ae1-task1-data-lake/warehouse/fact_works/') AS
SELECT
    w.doi,
    d.date_key,
    p.publisher_key,
    w.reference_count,
    w.is_referenced_by_count,
    w.author_count,
    1                        AS work_count,     -- additive measure
    COALESCE(w.type, 'unknown') AS type         -- partition column LAST
FROM "ade-ae1-task1-data-lake-db".cleaned_streamingcrossref w
LEFT JOIN dim_date d
       ON CAST(date_format(w.published_date, '%Y%m%d') AS integer) = d.date_key
LEFT JOIN dim_publisher p
       ON COALESCE(w.publisher, 'UNKNOWN') = p.publisher
WHERE w.doi IS NOT NULL;