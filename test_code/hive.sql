CREATE DATABASE crashes_db
LOCATION 'hdfs:///user/yz10488_nyu_edu/';

USE crashes_db;

CREATE EXTERNAL TABLE crashes_cleaned (
  crash_date STRING,
  crash_time STRING,
  borough STRING,
  zip_code STRING,
  number_of_persons_injured INT,
  number_of_persons_killed INT,
  severity INT
)
STORED AS PARQUET
LOCATION 'hdfs:///user/yz10488_nyu_edu/crashes_cleaned';

DESCRIBE crashes_cleaned;

SELECT * FROM crashes_cleaned LIMIT 10;