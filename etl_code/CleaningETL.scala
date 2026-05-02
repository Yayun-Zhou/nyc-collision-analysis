import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

// ============================================================
// ETL / CLEANING CODE
// Prerequisite: Run Profiling.scala first
// Input:  hdfs:///user/yz10488_nyu_edu/crashes.csv
// Output: hdfs:///user/yz10488_nyu_edu/crashes_final (Parquet)
// ============================================================

// Step 1: Define explicit schema (custom schema mapping)
// OLD CODE: used inferSchema=true which lets Spark guess types:
//   spark.read.option("inferSchema","true").csv(...)
// IMPROVEMENT: explicit StructType enforces correct types upfront.
// EVIDENCE from profiling: injured column contains "Unspecified"
//   string values mixed with numeric data. Under inferSchema, Spark
//   typed this column as String (confirmed by max_injured =
//   "Unspecified" in profiling output), making numeric operations
//   impossible. Explicit IntegerType casting silently converts
//   "Unspecified" to null, which is then removed by the isNotNull
//   filter in Step 6. This is a concrete example of why explicit
//   schema mapping is preferable to inferSchema for dirty datasets.
val crashes_schema = StructType(Array(
  StructField("CRASH DATE",                    StringType,  true),
  StructField("CRASH TIME",                    StringType,  true),
  StructField("BOROUGH",                       StringType,  true),
  StructField("ZIP CODE",                      StringType,  true),
  StructField("LATITUDE",                      DoubleType,  true),
  StructField("LONGITUDE",                     DoubleType,  true),
  StructField("LOCATION",                      StringType,  true),
  StructField("ON STREET NAME",                StringType,  true),
  StructField("CROSS STREET NAME",             StringType,  true),
  StructField("OFF STREET NAME",               StringType,  true),
  StructField("NUMBER OF PERSONS INJURED",     IntegerType, true),
  StructField("NUMBER OF PERSONS KILLED",      IntegerType, true),
  StructField("NUMBER OF PEDESTRIANS INJURED", IntegerType, true),
  StructField("NUMBER OF PEDESTRIANS KILLED",  IntegerType, true),
  StructField("NUMBER OF CYCLIST INJURED",     IntegerType, true),
  StructField("NUMBER OF CYCLIST KILLED",      IntegerType, true),
  StructField("NUMBER OF MOTORIST INJURED",    IntegerType, true),
  StructField("NUMBER OF MOTORIST KILLED",     IntegerType, true),
  StructField("CONTRIBUTING FACTOR VEHICLE 1", StringType,  true),
  StructField("CONTRIBUTING FACTOR VEHICLE 2", StringType,  true),
  StructField("CONTRIBUTING FACTOR VEHICLE 3", StringType,  true),
  StructField("CONTRIBUTING FACTOR VEHICLE 4", StringType,  true),
  StructField("CONTRIBUTING FACTOR VEHICLE 5", StringType,  true),
  StructField("COLLISION_ID",                  LongType,    true),
  StructField("VEHICLE TYPE CODE 1",           StringType,  true),
  StructField("VEHICLE TYPE CODE 2",           StringType,  true),
  StructField("VEHICLE TYPE CODE 3",           StringType,  true),
  StructField("VEHICLE TYPE CODE 4",           StringType,  true),
  StructField("VEHICLE TYPE CODE 5",           StringType,  true)
))

// Step 2: Load raw data using explicit schema
val df_raw = (
  spark.read
    .option("header", "true")
    .schema(crashes_schema)
    .csv("hdfs:///user/yz10488_nyu_edu/crashes.csv")
)

val raw_count = df_raw.count()
println(s"[ETL-1] Raw record count: $raw_count")

// Step 3: Rename all columns needed for downstream analytics
// OLD CODE: only renamed 6 columns, losing street names,
//   coordinates and contributing factors, making intersection
//   and factor analysis impossible:
//   df.withColumnRenamed("CRASH DATE","crash_date")
//     .withColumnRenamed("BOROUGH","borough")
//     .withColumnRenamed("ZIP CODE","zip_code")
//     .withColumnRenamed("NUMBER OF PERSONS INJURED","injured")
//     .withColumnRenamed("NUMBER OF PERSONS KILLED","killed")
// IMPROVEMENT: retain all fields required for intersection,
//   temporal, factor, and ethical analyses
val df_renamed = (
  df_raw
    .withColumnRenamed("CRASH DATE",                    "crash_date_raw")
    .withColumnRenamed("CRASH TIME",                    "crash_time_raw")
    .withColumnRenamed("BOROUGH",                       "borough")
    .withColumnRenamed("ZIP CODE",                      "zip_code")
    .withColumnRenamed("LATITUDE",                      "latitude")
    .withColumnRenamed("LONGITUDE",                     "longitude")
    .withColumnRenamed("ON STREET NAME",                "on_street_name")
    .withColumnRenamed("CROSS STREET NAME",             "cross_street_name")
    .withColumnRenamed("NUMBER OF PERSONS INJURED",     "injured")
    .withColumnRenamed("NUMBER OF PERSONS KILLED",      "killed")
    .withColumnRenamed("NUMBER OF PEDESTRIANS INJURED", "ped_injured")
    .withColumnRenamed("NUMBER OF PEDESTRIANS KILLED",  "ped_killed")
    .withColumnRenamed("NUMBER OF CYCLIST INJURED",     "cyclist_injured")
    .withColumnRenamed("NUMBER OF CYCLIST KILLED",      "cyclist_killed")
    .withColumnRenamed("NUMBER OF MOTORIST INJURED",    "motorist_injured")
    .withColumnRenamed("NUMBER OF MOTORIST KILLED",     "motorist_killed")
    .withColumnRenamed("CONTRIBUTING FACTOR VEHICLE 1", "factor_1")
    .withColumnRenamed("CONTRIBUTING FACTOR VEHICLE 2", "factor_2")
    .withColumnRenamed("CONTRIBUTING FACTOR VEHICLE 3", "factor_3")
    .withColumnRenamed("CONTRIBUTING FACTOR VEHICLE 4", "factor_4")
    .withColumnRenamed("CONTRIBUTING FACTOR VEHICLE 5", "factor_5")
    .withColumnRenamed("COLLISION_ID",                  "collision_id")
)

// Step 4: Type casting and text normalization
// OLD CODE issue: crash_time cast to TIMESTAMP produced
//   1970-01-01 epoch prefix:
//   .withColumn("crash_time", to_timestamp($"crash_time","H:mm"))
//   Result: "1970-01-01 14:30:00" - date prefix is meaningless
// IMPROVEMENT: extract hour integer only, sufficient for temporal
//   analysis and avoids storing a misleading timestamp

val df_typed = (
  df_renamed
    .withColumn("crash_date",
      to_date($"crash_date_raw", "MM/dd/yyyy"))
    .withColumn("crash_hour",
      hour(to_timestamp($"crash_time_raw", "H:mm")))
    .withColumn("crash_year",
      year(to_date($"crash_date_raw", "MM/dd/yyyy")))
    .withColumn("crash_month",
      month(to_date($"crash_date_raw", "MM/dd/yyyy")))
    .withColumn("on_street_name",
      upper(trim($"on_street_name")))
    .withColumn("cross_street_name",
      upper(trim($"cross_street_name")))
    .withColumn("factor_1", upper(trim($"factor_1")))
    .withColumn("factor_2", upper(trim($"factor_2")))
    .withColumn("factor_3", upper(trim($"factor_3")))
    .withColumn("factor_4", upper(trim($"factor_4")))
    .withColumn("factor_5", upper(trim($"factor_5")))
    .drop("crash_date_raw", "crash_time_raw")
)

// Step 5: Borough classification
// Profiling findings informed this three-way classification:
//
// INTER-BOROUGH: on_street_name matches highway/bridge keywords.
//   These roads cross borough boundaries so borough is intentionally
//   left blank by NYPD — not a data quality issue.
//   Keywords cover full set of abbreviations confirmed in profiling:
//   BRIDGE, EXPRESSWAY, EXPWY, EXPY, PARKWAY, PKWY,
//   TUNNEL, TURNPIKE, HIGHWAY, BLVD, DRIVE
//
// UNKNOWN: all remaining null-borough records — either systematic
//   reporting gaps (profiling showed peak null rate of 38.12% in
//   2017, improving to 19.91% by 2025) or records with no location
//   information at all (18.75% of null-borough records).
//   These are retained for temporal and factor analyses but excluded
//   from borough-level and intersection analyses.
//
// Valid borough: the 5 canonical names confirmed in profiling.
//   Single dirty value "0" (1 record) treated same as null.
val highway_pattern = (
  "BRIDGE|EXPRESSWAY|EXPWY|EXPY|PARKWAY|PKWY|" +
  "TUNNEL|TURNPIKE|HIGHWAY|BLVD|DRIVE"
)

val df_borough = (
  df_typed
    .withColumn("borough",
      when(
        $"borough".isNotNull &&
        $"borough" =!= "" &&
        $"borough" =!= "0",
        $"borough"
      ).when(
        $"on_street_name".isNotNull &&
        $"on_street_name" =!= "" &&
        upper($"on_street_name").rlike(highway_pattern),
        "INTER-BOROUGH"
      ).otherwise("UNKNOWN"))
)

// Step 6: Count dropped records per filter reason
// OLD CODE: 4 separate count() actions = 4 full scans of df_typed
//   val count_no_date = df_typed.filter($"crash_date".isNull).count()
//   val count_no_hour = df_typed.filter($"crash_hour".isNull).count()
//   val count_no_borough = df_typed.filter(...).count()
//   val count_no_cas = df_typed.filter(...).count()
// IMPROVEMENT: combine all drop counts into a single agg()
//   so df_borough is scanned exactly once for all metrics
//
// Note on "Unspecified" values:
//   injured/killed columns: defined as IntegerType in explicit schema,
//   so "Unspecified" strings are automatically cast to null on read —
//   captured by the isNull check below, no separate handling needed.
//   factor columns: defined as StringType, "Unspecified" is retained
//   as a string and filtered out later in Analytics.scala during
//   the wide-to-long transform (Analysis D).

val drop_counts = (
  df_borough.agg(
    sum(when($"crash_date".isNull, 1).otherwise(0))
      .alias("no_date"),
    sum(when($"crash_hour".isNull, 1).otherwise(0))
      .alias("no_hour"),
    sum(when($"injured".isNull || $"killed".isNull, 1).otherwise(0))
      .alias("no_casualty_fields")
  )
).first()

println(s"[ETL-2] Dropped - invalid date:        ${drop_counts.getAs[Long]("no_date")}")
println(s"[ETL-2] Dropped - invalid hour:        ${drop_counts.getAs[Long]("no_hour")}")
println(s"[ETL-2] Dropped - null injured/killed: ${drop_counts.getAs[Long]("no_casualty_fields")}")

// Step 7: Apply filters
// Note: borough filter removed — NULL boroughs are now classified
// as INTER-BOROUGH or UNKNOWN in Step 5, so no records are lost
// due to missing borough. Only truly unusable records are dropped.
val df_valid = (
  df_borough
    .filter($"crash_date".isNotNull)
    .filter($"crash_hour".isNotNull)
    .filter($"injured".isNotNull && $"killed".isNotNull)
)

// Step 8: Feature engineering
val df_feature = (
  df_valid
    // Severity score: killed weighted 3x injuries
    // Rationale: a fatality is categorically different from an
    // injury in terms of irreversibility and social cost.
    // The 3x weight is a design choice; its appropriateness
    // will be validated in Analytics step G1 sanity check.
    .withColumn("severity",
      $"killed" * 3 + $"injured")
    .withColumn("has_any_casualty",
      when($"injured" > 0 || $"killed" > 0, 1).otherwise(0))

    // Time period classification: coarse-grained grouping for
    // readability in addition to fine-grained crash_hour (0-23).
    // Both are used in Analytics — crash_hour for hourly trend,
    // time_period for period-level comparison.
    .withColumn("time_period",
      when($"crash_hour" >= 6  && $"crash_hour" < 10, "morning_rush")
      .when($"crash_hour" >= 10 && $"crash_hour" < 16, "midday")
      .when($"crash_hour" >= 16 && $"crash_hour" < 20, "evening_rush")
      .when($"crash_hour" >= 20 || $"crash_hour" < 6,  "overnight")
      .otherwise("unknown"))

    // CHALLENGE: Intersection key construction
    // Problem 1: on_street_name (21.92% null) and cross_street_name
    //   (38.28% null) confirmed in profiling — records missing
    //   either street name cannot be assigned an intersection key
    //   and are excluded from intersection analysis only.
    // Problem 2: "BROADWAY & 5 AVE" and "5 AVE & BROADWAY" are the
    //   same intersection but produce different strings — solved by
    //   sorting street names alphabetically before concatenating,
    //   ensuring both directions map to the same key.
    .withColumn("intersection_key",
      when(
        $"on_street_name".isNotNull && $"cross_street_name".isNotNull &&
        $"on_street_name" =!= "" && $"cross_street_name" =!= "",
        when($"on_street_name" < $"cross_street_name",
          concat($"on_street_name", lit(" & "), $"cross_street_name"))
        .otherwise(
          concat($"cross_street_name", lit(" & "), $"on_street_name"))
      ).otherwise(null))
)

// Step 9: Report borough classification counts and data loss rate
val borough_counts = (
  df_feature
    .groupBy("borough")
    .count()
    .orderBy(desc("count"))
)
println("[ETL-3] Borough classification result:")
(borough_counts.show())

val cleaned_count = df_feature.count()
val loss_pct = (raw_count - cleaned_count).toDouble / raw_count * 100
println(f"[ETL-4] Cleaned count: $cleaned_count")
println(f"[ETL-4] Data loss rate: $loss_pct%.2f%%")

// Step 10: Write to HDFS as Parquet partitioned by borough
// SCALABILITY optimization 1: partitionBy(borough) enables
//   partition pruning — queries filtering on borough only scan
//   that partition's files, not the full dataset
// SCALABILITY optimization 2: repartition() before write ensures
//   balanced file sizes per partition, avoiding small-file
//   overhead on HDFS which degrades read performance
(
  df_feature
    .repartition($"borough")
    .write
    .mode("overwrite")
    .partitionBy("borough")
    .parquet("hdfs:///user/yz10488_nyu_edu/crashes_final")
)

println("[ETL-5] Parquet data written to HDFS. ETL complete.")

// Step 11: Grant read access to graders
// hdfs dfs -setfacl -R -m user:adm209_nyu_edu:r-x /user/yz10488_nyu_edu/crashes_final
// hdfs dfs -setfacl -R -m user:pd2672_nyu_edu:r-x /user/yz10488_nyu_edu/crashes_final