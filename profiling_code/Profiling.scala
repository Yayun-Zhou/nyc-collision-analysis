import org.apache.spark.sql.functions._

// ============================================================
// PROFILING CODE
// Purpose: Understand data quality before cleaning decisions
// Run this FIRST to inform ETL parameter choices
// Input:  hdfs:///user/yz10488_nyu_edu/crashes.csv
// Output: printed statistics only, no files written
// ============================================================

// Step 1: Load raw data
val df_raw = (
  spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv("hdfs:///user/yz10488_nyu_edu/crashes.csv")
)

// Step 2: Total record count (baseline for loss rate calculation)
val raw_count = df_raw.count()
println(s"=== [P-1] Total raw records: $raw_count ===")

// Step 3: Rename key columns for easier profiling
val df_p = (
  df_raw
    .withColumnRenamed("BOROUGH",                       "borough")
    .withColumnRenamed("LATITUDE",                      "latitude")
    .withColumnRenamed("LONGITUDE",                     "longitude")
    .withColumnRenamed("ON STREET NAME",                "on_street_name")
    .withColumnRenamed("CROSS STREET NAME",             "cross_street_name")
    .withColumnRenamed("LOCATION",                      "location")
    .withColumnRenamed("NUMBER OF PERSONS INJURED",     "injured")
    .withColumnRenamed("NUMBER OF PERSONS KILLED",      "killed")
    .withColumnRenamed("CRASH DATE",                    "crash_date")
    .withColumnRenamed("CRASH TIME",                    "crash_time")
    .withColumnRenamed("ZIP CODE",                      "zip_code")
    .withColumnRenamed("CONTRIBUTING FACTOR VEHICLE 1", "factor_1")
    .withColumnRenamed("CONTRIBUTING FACTOR VEHICLE 2", "factor_2")
    .withColumnRenamed("CONTRIBUTING FACTOR VEHICLE 3", "factor_3")
    .withColumnRenamed("CONTRIBUTING FACTOR VEHICLE 4", "factor_4")
    .withColumnRenamed("CONTRIBUTING FACTOR VEHICLE 5", "factor_5")
)

// SCALABILITY: cache df_p since it is reused across all profiling steps
// without cache, each action re-reads and re-parses the CSV from HDFS
df_p.cache()
val total = df_p.count().toDouble

// Step 4: Combined single-pass null/missing rate statistics
// OLD: separate actions for each metric, each triggered a full scan
//   df_p.select(round(sum(when(...)))).show()  <- scan 1
//   df_p.filter(...).count()                   <- scan 2
//   df_p.select(min(...), max(...)).show()      <- scan 3
// IMPROVEMENT: combine all single-pass metrics into one agg()
// so the dataset is scanned exactly once for null rates,
// value ranges, and zero-casualty count simultaneously
println("=== [P-2] Combined single-pass null rate statistics ===")
(
  df_p.agg(
    // null/missing rates for all key columns
    round(sum(when($"crash_date".isNull, 1).otherwise(0))
      / total * 100, 2).alias("pct_null_crash_date"),
    round(sum(when($"crash_time".isNull, 1).otherwise(0))
      / total * 100, 2).alias("pct_null_crash_time"),
    round(sum(when($"borough".isNull || $"borough" === "", 1).otherwise(0))
      / total * 100, 2).alias("pct_null_borough"),
    round(sum(when($"zip_code".isNull || $"zip_code" === "", 1).otherwise(0))
      / total * 100, 2).alias("pct_null_zipcode"),
    round(sum(when($"injured".isNull, 1).otherwise(0))
      / total * 100, 2).alias("pct_null_injured"),
    round(sum(when($"killed".isNull, 1).otherwise(0))
      / total * 100, 2).alias("pct_null_killed"),
    round(sum(when($"on_street_name".isNull || $"on_street_name" === "", 1).otherwise(0))
      / total * 100, 2).alias("pct_null_on_street"),
    round(sum(when($"cross_street_name".isNull || $"cross_street_name" === "", 1).otherwise(0))
      / total * 100, 2).alias("pct_null_cross_street"),
    round(sum(when($"location".isNull, 1).otherwise(0))
      / total * 100, 2).alias("pct_null_location"),
    round(sum(when($"latitude".isNull || $"latitude" === "0", 1).otherwise(0))
      / total * 100, 2).alias("pct_null_latitude"),
    // null rates for all 5 contributing factor columns
    round(sum(when($"factor_1".isNull || $"factor_1" === "", 1).otherwise(0))
      / total * 100, 2).alias("pct_null_factor_1"),
    round(sum(when($"factor_2".isNull || $"factor_2" === "", 1).otherwise(0))
      / total * 100, 2).alias("pct_null_factor_2"),
    round(sum(when($"factor_3".isNull || $"factor_3" === "", 1).otherwise(0))
      / total * 100, 2).alias("pct_null_factor_3"),
    round(sum(when($"factor_4".isNull || $"factor_4" === "", 1).otherwise(0))
      / total * 100, 2).alias("pct_null_factor_4"),
    round(sum(when($"factor_5".isNull || $"factor_5" === "", 1).otherwise(0))
      / total * 100, 2).alias("pct_null_factor_5"),
    // value ranges (check for negatives or implausible values)
    min("injured").alias("min_injured"),
    max("injured").alias("max_injured"),
    min("killed").alias("min_killed"),
    max("killed").alias("max_killed"),
    // zero-casualty rate (informs dual-analysis decision in Analytics)
    sum(when($"injured" === 0 && $"killed" === 0, 1).otherwise(0))
      .alias("zero_casualty_count")
  )
).show()

// run Profiling_explore.scala to further investigate the high null rate in "borough" column

// Step 5: Borough value distribution
// Detects dirty values like "0", "BKLYN", "BK" needing normalization in ETL
println("=== [P-3] Borough value distribution (check for dirty values) ===")
(
  df_p
    .groupBy("borough")
    .count()
    .orderBy(desc("count"))
).show(20)


// Step 6: Contributing factor value distribution
// Checks for variations of UNSPECIFIED and empty strings
// across all 5 factor columns to inform ETL filtering logic
println("=== [P-4] Factor_1 value distribution ===")
(
  df_p
    .groupBy("factor_1")
    .count()
    .orderBy(desc("count"))
).show(20, truncate = false)

println("=== [P-5] Factor_2 value distribution ===")
(
  df_p
    .groupBy("factor_2")
    .count()
    .orderBy(desc("count"))
).show(20, truncate = false)

println("=== [P-6] Factor_3 value distribution ===")
(
  df_p
    .groupBy("factor_3")
    .count()
    .orderBy(desc("count"))
).show(20, truncate = false)

println("=== [P-7] Factor_4 value distribution ===")
(
  df_p
    .groupBy("factor_4")
    .count()
    .orderBy(desc("count"))
).show(20, truncate = false)

println("=== [P-8] Factor_5 value distribution ===")
(
  df_p
    .groupBy("factor_5")
    .count()
    .orderBy(desc("count"))
).show(20, truncate = false)

// Release memory after all profiling steps are complete
df_p.unpersist()
println("[PROFILING] Complete.")