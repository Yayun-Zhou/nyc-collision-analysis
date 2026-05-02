CREATE DATABASE crashes_hw7_db LOCATION 'hdfs:///user/yz10488_nyu_edu/';

USE crashes_hw7_db;

CREATE EXTERNAL TABLE crashes_hw7 (
  crash_date DATE,
  crash_time TIMESTAMP,
  borough STRING,
  zip_code STRING,
  injured INT,
  killed INT,
  has_any_casualty INT,
  severity INT
)
STORED AS PARQUET
LOCATION 'hdfs:///user/yz10488_nyu_edu/crashes_hw7';

DESCRIBE crashes_hw7;

SELECT * FROM crashes_hw7 LIMIT 10;

-- For each borough, consider number of injured and killed people, 
-- as well as the severity of crashes.
-- Compute the average, median, mode, and standard deviation for each of these three metrics

-- Average
SELECT borough,
       AVG(injured) AS avg_injured,
       AVG(killed) AS avg_killed,
       AVG(severity) AS avg_severity
FROM crashes_hw7
GROUP BY borough
ORDER BY avg_severity DESC;

-- Median
SELECT borough,
       percentile_approx(injured, 0.5) AS median_injured,
       percentile_approx(killed, 0.5) AS median_killed,
       percentile_approx(severity, 0.5) AS median_severity
FROM crashes_hw7
GROUP BY borough;

-- Mode
SELECT borough, injured AS mode_injured, cnt
FROM (
    SELECT borough, injured, COUNT(*) AS cnt,
           ROW_NUMBER() OVER (PARTITION BY borough ORDER BY COUNT(*) DESC) AS rn
    FROM crashes_hw7
    GROUP BY borough, injured
) t
WHERE rn = 1;

SELECT borough, killed AS mode_killed, cnt
FROM (
    SELECT borough, killed, COUNT(*) AS cnt,
              ROW_NUMBER() OVER (PARTITION BY borough ORDER BY COUNT(*) DESC) AS rn
    FROM crashes_hw7
    GROUP BY borough, killed
) t
WHERE rn = 1;

SELECT borough, severity AS mode_severity, cnt
FROM (
    SELECT borough, severity, COUNT(*) AS cnt,
                ROW_NUMBER() OVER (PARTITION BY borough ORDER BY COUNT(*) DESC) AS rn 
    FROM crashes_hw7
    GROUP BY borough, severity
) t
WHERE rn = 1;

-- Standard Deviation
SELECT borough,
       STDDEV(injured) AS stddev_injured,
       STDDEV(killed) AS stddev_killed,
       STDDEV(severity) AS stddev_severity
FROM crashes_hw7
GROUP BY borough;