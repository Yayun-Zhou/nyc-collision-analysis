-- ============================================================
-- HIVE QUERIES
-- Prerequisite: CleaningETL.scala must have completed
-- Input: hdfs:///user/yz10488_nyu_edu/crashes_final (Parquet)
-- Purpose: (1) Create external table over Spark-written Parquet
--          (2) Verify key Spark analytics results via SQL
--          (3) Demonstrate Hive as a Big Data tool alongside Spark
-- ============================================================

-- Step 1: Create database
CREATE DATABASE IF NOT EXISTS crashes_final_db
LOCATION 'hdfs:///user/yz10488_nyu_edu/';

USE crashes_final_db;

-- Step 2: Create external table
-- Improvement over HW7: includes all analysis fields,
-- partitioned by borough matching Spark ETL output.
-- Borough values: BROOKLYN, QUEENS, MANHATTAN, BRONX,
-- STATEN ISLAND, INTER-BOROUGH, UNKNOWN
-- OLD (HW7): only 8 columns, no street names, no factors, no time fields
-- IMPROVEMENT: 27 columns retaining all fields needed for analysis
CREATE EXTERNAL TABLE IF NOT EXISTS crashes_final (
  zip_code           STRING,
  latitude           DOUBLE,
  longitude          DOUBLE,
  on_street_name     STRING,
  cross_street_name  STRING,
  injured            INT,
  killed             INT,
  ped_injured        INT,
  ped_killed         INT,
  cyclist_injured    INT,
  cyclist_killed     INT,
  motorist_injured   INT,
  motorist_killed    INT,
  factor_1           STRING,
  factor_2           STRING,
  factor_3           STRING,
  factor_4           STRING,
  factor_5           STRING,
  collision_id       BIGINT,
  crash_date         DATE,
  crash_hour         INT,
  crash_year         INT,
  crash_month        INT,
  has_any_casualty   INT,
  severity           INT,
  intersection_key   STRING,
  time_period        STRING
)
PARTITIONED BY (borough STRING)
STORED AS PARQUET
LOCATION 'hdfs:///user/yz10488_nyu_edu/crashes_final';

-- Step 3: Recover partition metadata written by Spark
-- Required because Spark wrote partitions directly to HDFS
-- without registering them in Hive metastore
MSCK REPAIR TABLE crashes_final;

-- Step 4: Verify table loaded correctly
DESCRIBE crashes_final;

-- Step 5: Verify record counts match Spark output (2,252,545 total)
SELECT borough, COUNT(*) AS record_count
FROM crashes_final
GROUP BY borough
ORDER BY record_count DESC;

-- ============================================================
-- VERIFICATION QUERY A: Year-over-year trend
-- Expected: matches Spark A1 output
-- SCALABILITY: GROUP BY on crash_year is a single-pass scan;
--   Parquet columnar storage means only crash_year, killed,
--   injured, severity columns are read from disk
-- ============================================================
SELECT
  crash_year,
  COUNT(*)                                    AS total_crashes,
  SUM(killed)                                 AS total_killed,
  SUM(injured)                                AS total_injured,
  ROUND(AVG(severity), 4)                     AS avg_severity,
  ROUND(SUM(killed) / COUNT(*) * 1000, 4)    AS fatality_rate_per_1000
FROM crashes_final
GROUP BY crash_year
ORDER BY crash_year;

-- ============================================================
-- VERIFICATION QUERY B: Borough risk ranking
-- Expected: matches Spark B1/B2 output
-- SCALABILITY: partition pruning applies when WHERE borough = X
--   is used — Hive only scans the matching partition file
-- ============================================================
SELECT
  borough,
  COUNT(*)              AS total_crashes,
  SUM(severity)         AS total_severity,
  ROUND(AVG(severity), 4) AS avg_severity,
  SUM(killed)           AS total_killed
FROM crashes_final
WHERE borough IN ('BROOKLYN','QUEENS','MANHATTAN','BRONX','STATEN ISLAND')
GROUP BY borough
ORDER BY avg_severity DESC;

-- ============================================================
-- VERIFICATION QUERY C: INTER-BOROUGH vs city boroughs
-- Expected: INTER-BOROUGH has highest avg_severity (0.4693)
-- ============================================================
SELECT
  borough,
  COUNT(*)                                  AS total_crashes,
  SUM(killed)                               AS total_killed,
  ROUND(AVG(severity), 4)                   AS avg_severity,
  ROUND(SUM(killed) / COUNT(*) * 1000, 4)  AS fatality_rate_per_1000
FROM crashes_final
WHERE borough != 'UNKNOWN'
GROUP BY borough
ORDER BY avg_severity DESC;

-- ============================================================
-- VERIFICATION QUERY D1: Hourly risk — all crashes
-- Expected: hour 16 most crashes, hour 23 highest avg_severity
-- SCALABILITY: WHERE and GROUP BY on crash_hour uses columnar
--   Parquet to read only the crash_hour and severity columns
-- ============================================================
SELECT
  crash_hour,
  time_period,
  COUNT(*)                  AS total_crashes,
  ROUND(AVG(severity), 4)   AS avg_severity_all,
  SUM(killed)               AS total_killed
FROM crashes_final
GROUP BY crash_hour, time_period
ORDER BY crash_hour;

-- ============================================================
-- VERIFICATION QUERY D2: Hourly risk — casualty only
-- Expected: overnight hours show highest avg_severity_casualty
-- ============================================================
SELECT
  crash_hour,
  time_period,
  COUNT(*)                  AS casualty_crashes,
  ROUND(AVG(severity), 4)   AS avg_severity_casualty
FROM crashes_final
WHERE has_any_casualty = 1
GROUP BY crash_hour, time_period
ORDER BY crash_hour;

-- ============================================================
-- VERIFICATION QUERY E: Contributing factor analysis
-- Note: Hive does not support the wide-to-long union pattern
-- as efficiently as Spark. Only factor_1 is queried here
-- as a representative verification. Full multi-column
-- analysis was done in Spark Analytics.scala Analysis E.
-- Expected top factor by occurrence: DRIVER INATTENTION (562,916)
-- Expected top factor by avg_severity: UNSAFE SPEED / TRAFFIC
--   CONTROL DISREGARDED (both ~0.75+)
-- SCALABILITY: HAVING COUNT(*) >= 10 filters early,
--   reducing data passed to ORDER BY
-- ============================================================

-- E-verify-1: Factor_1 by occurrence
SELECT
  factor_1                  AS factor,
  COUNT(*)                  AS occurrence,
  ROUND(AVG(severity), 4)   AS avg_severity,
  SUM(killed)               AS total_killed
FROM crashes_final
WHERE factor_1 IS NOT NULL
  AND TRIM(factor_1) != ''
  AND UPPER(TRIM(factor_1)) != 'UNSPECIFIED'
GROUP BY factor_1
HAVING COUNT(*) >= 10
ORDER BY occurrence DESC
LIMIT 20;

-- E-verify-2: Factor_1 by avg_severity
SELECT
  factor_1                  AS factor,
  COUNT(*)                  AS occurrence,
  ROUND(AVG(severity), 4)   AS avg_severity,
  SUM(killed)               AS total_killed
FROM crashes_final
WHERE factor_1 IS NOT NULL
  AND TRIM(factor_1) != ''
  AND UPPER(TRIM(factor_1)) != 'UNSPECIFIED'
GROUP BY factor_1
HAVING COUNT(*) >= 10
ORDER BY avg_severity DESC
LIMIT 20;

-- ============================================================
-- VERIFICATION QUERY F: Top 20 dangerous intersections
-- Expected: MAJOR DEEGAN EXPWY & W FORDHAM RD ranks #1
--   with total_severity 401
-- SCALABILITY: WHERE on intersection_key filters early;
--   HAVING COUNT(*) >= 5 reduces data before ORDER BY sort
-- ============================================================
SELECT
  intersection_key,
  borough,
  COUNT(*)              AS total_crashes,
  SUM(severity)         AS total_severity,
  SUM(killed)           AS total_killed,
  ROUND(AVG(severity), 4) AS avg_severity
FROM crashes_final
WHERE intersection_key IS NOT NULL
  AND borough != 'UNKNOWN'
GROUP BY intersection_key, borough
HAVING COUNT(*) >= 5
ORDER BY total_severity DESC
LIMIT 20;

-- ============================================================
-- ETHICAL AUDIT QUERY: Missing intersection key by borough
-- Expected: BRONX has highest missing rate (27.51%)
-- ============================================================
SELECT
  borough,
  COUNT(*)                                                              AS total,
  SUM(CASE WHEN intersection_key IS NULL THEN 1 ELSE 0 END)            AS missing_intersection,
  ROUND(
    SUM(CASE WHEN intersection_key IS NULL THEN 1 ELSE 0 END)
    * 100.0 / COUNT(*), 2)                                             AS pct_missing,
  ROUND(
    SUM(CASE WHEN intersection_key IS NOT NULL THEN 1 ELSE 0 END)
    * 100.0 / COUNT(*), 2)                                             AS pct_coverage
FROM crashes_final
WHERE borough IN ('BROOKLYN','QUEENS','MANHATTAN','BRONX','STATEN ISLAND')
GROUP BY borough
ORDER BY pct_missing DESC;

-- ============================================================
-- BONUS QUERY: Monthly severity trend
-- Expected: winter months (12,1,2) show lowest avg_severity,
--   summer (6,7,8) show highest — opposite of hypothesis
-- ============================================================
SELECT
  crash_month,
  COUNT(*)                  AS total_crashes,
  ROUND(AVG(severity), 4)   AS avg_severity
FROM crashes_final
WHERE borough IN ('BROOKLYN','QUEENS','MANHATTAN','BRONX','STATEN ISLAND')
GROUP BY crash_month
ORDER BY crash_month;