-- =====================================================================
-- OLAP queries against the star schema
-- =====================================================================


-- One denormalised view per star makes OLAP queries readable.

CREATE OR REPLACE VIEW collisions_analysis AS
SELECT f.dr_number, f.victim_age, f.latitude, f.longitude, f.collision_count,
       a.area_name, v.victim_sex, v.victim_descent,
       d.full_date, d.year, d.quarter, d.month, d.month_name, d.day_of_week
FROM fact_collisions f
JOIN dim_date d   ON f.date_key = d.date_key
JOIN dim_area a   ON f.area_key = a.area_key
JOIN dim_victim v ON f.victim_key = v.victim_key;

CREATE OR REPLACE VIEW works_analysis AS
SELECT f.doi, f.reference_count, f.is_referenced_by_count, f.author_count, f.work_count,
       t.type, p.publisher, p.publisher_location,
       d.full_date, d.year, d.quarter, d.month, d.month_name
FROM fact_works f
JOIN dim_date d      ON f.date_key = d.date_key
JOIN dim_publisher p ON f.publisher_key = p.publisher_key
JOIN dim_type t      ON f.type = t.type;


-- ========== ROLL-UP (climb the hierarchy: day -> month -> year) =============

-- Collisions rolled up to monthly totals per area
SELECT area_name, year, month, month_name,
       SUM(collision_count) AS monthly_collisions
FROM collisions_analysis
GROUP BY area_name, year, month, month_name
ORDER BY area_name, year, month;

-- Highest-level roll-up: collisions per year
SELECT year, SUM(collision_count) AS yearly_collisions
FROM collisions_analysis
GROUP BY year
ORDER BY year;


-- ========== DRILL-DOWN (descend the hierarchy: year -> quarter -> area) =====

-- Start: total collisions per year
SELECT year, SUM(collision_count) AS collisions
FROM collisions_analysis GROUP BY year ORDER BY year;

-- Drill into a year, by quarter
SELECT year, quarter, SUM(collision_count) AS collisions
FROM collisions_analysis
WHERE year = 2022
GROUP BY year, quarter
ORDER BY quarter;

-- Drill further: within that year, by area
SELECT area_name, SUM(collision_count) AS collisions
FROM collisions_analysis
WHERE year = 2022
GROUP BY area_name
ORDER BY collisions DESC;


-- ========== SLICE (fix ONE dimension) ======================================

-- Slice collisions to a single year, view by area + victim sex
SELECT area_name, victim_sex, SUM(collision_count) AS collisions
FROM collisions_analysis
WHERE year = 2022
GROUP BY area_name, victim_sex
ORDER BY area_name, collisions DESC;


-- ========== DICE (fix MULTIPLE dimensions) =================================

-- Dice: one year, one quarter, female victims only, by area
SELECT area_name, month_name, SUM(collision_count) AS collisions
FROM collisions_analysis
WHERE year = 2022 AND quarter = 1 AND victim_sex = 'F'
GROUP BY area_name, month_name
ORDER BY area_name;


-- ========== PIVOT (rotate: quarters as columns) ============================

SELECT area_name,
       SUM(CASE WHEN quarter = 1 THEN collision_count ELSE 0 END) AS q1,
       SUM(CASE WHEN quarter = 2 THEN collision_count ELSE 0 END) AS q2,
       SUM(CASE WHEN quarter = 3 THEN collision_count ELSE 0 END) AS q3,
       SUM(CASE WHEN quarter = 4 THEN collision_count ELSE 0 END) AS q4,
       SUM(collision_count) AS total
FROM collisions_analysis
WHERE year = 2022
GROUP BY area_name
ORDER BY total DESC;


-- ========== CROSSREF STAR: trends + correlation ============================

-- Roll-up: publications per year by work type
SELECT year, type, SUM(work_count) AS works
FROM works_analysis
WHERE year IS NOT NULL
GROUP BY year, type
ORDER BY year, works DESC;

-- Correlation: do works citing more also get cited more?
SELECT ROUND(corr(reference_count, is_referenced_by_count), 3) AS r,
       COUNT(*) AS n
FROM works_analysis
WHERE reference_count IS NOT NULL AND is_referenced_by_count IS NOT NULL;

-- Roll-up: citation/reference/author profile per type
SELECT type,
       SUM(work_count)                       AS works,
       ROUND(AVG(reference_count), 1)        AS avg_refs,
       ROUND(AVG(is_referenced_by_count), 1) AS avg_citations,
       ROUND(AVG(author_count), 1)           AS avg_authors
FROM works_analysis
GROUP BY type
ORDER BY works DESC;

-- Top publishers by output
SELECT publisher, SUM(work_count) AS works
FROM works_analysis
WHERE publisher <> 'UNKNOWN'
GROUP BY publisher
ORDER BY works DESC
LIMIT 10;


-- ========== OPTIMISATION (partition pruning) ==========================

-- Broad: aggregates a real measure across ALL partitions
SELECT year, SUM(collision_count) AS total
FROM fact_collisions
GROUP BY year;

-- Pruned: same measure, single partition
SELECT SUM(collision_count) AS total
FROM fact_collisions
WHERE year = '2022';