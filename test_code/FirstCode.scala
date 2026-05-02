import org.apache.spark.sql.functions._

// ==================================================
// 1. Load Data
// ==================================================

val df = (
  spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv("hdfs:///user/yz10488_nyu_edu/crashes.csv")
)

// ==================================================
// 2. Rename Columns
// ==================================================

val df2 = (
  df
    .withColumnRenamed("CRASH DATE", "crash_date")
    .withColumnRenamed("CRASH TIME", "crash_time")
    .withColumnRenamed("BOROUGH", "borough")
    .withColumnRenamed("ZIP CODE", "zip_code")
    .withColumnRenamed("NUMBER OF PERSONS INJURED", "injured")
    .withColumnRenamed("NUMBER OF PERSONS KILLED", "killed")
)

// ==================================================
// 3. Cleaning + Type Casting
// - Text Formatting: trim and upper case for borough
// - Data Formatting: date and time parsing, numeric casting for injured and killed
// ==================================================

val df_cleaned = (
  df2
    // text normalization
    .withColumn("borough", upper(trim($"borough")))

    // date
    .withColumn("crash_date", to_date($"crash_date", "MM/dd/yyyy"))

    // time
    .withColumn("crash_time", to_timestamp($"crash_time", "H:mm"))

    // numeric
    .withColumn("injured", $"injured".cast("int"))
    .withColumn("killed", $"killed".cast("int"))
)

// ==================================================
// 4. Remove Invalid Data
// ==================================================

val df_valid = (
  df_cleaned
    .filter($"crash_date".isNotNull)
    .filter($"crash_time".isNotNull)
    .filter($"borough".isNotNull)
    .filter($"borough" =!= "0")
    .filter($"injured".isNotNull)
    .filter($"killed".isNotNull)
)

// ==================================================
// 5. Feature Engineering
// ==================================================

val df_feature = (
  df_valid
    // binary column
    .withColumn(
      "has_any_casualty",
      when($"injured" > 0 || $"killed" > 0, 1).otherwise(0)
    )
    // severity
    .withColumn(
      "severity",
      $"killed" * 3 + $"injured"
    )
)

// ==================================================
// 6. Statistics（ Mean, Median, Mode, Stddev ）
// ==================================================

println("=== Mean ===")

(
  df_feature.select(
    avg("injured").alias("mean_injured"),
    avg("killed").alias("mean_killed"),
    avg("severity").alias("mean_severity")
  )
).show()

// ---------- Median ----------
println("=== Median ===")

println("injured median:")
df_feature.stat.approxQuantile("injured", Array(0.5), 0.01).foreach(println)

println("killed median:")
df_feature.stat.approxQuantile("killed", Array(0.5), 0.01).foreach(println)

println("severity median:")
df_feature.stat.approxQuantile("severity", Array(0.5), 0.01).foreach(println)

// ---------- Mode ----------
println("=== Mode ===")

println("injured mode:")
(
  df_feature.groupBy("injured")
    .count()
    .orderBy(desc("count"))
    .limit(1)
).show()

println("killed mode:")
(
  df_feature.groupBy("killed")
    .count()
    .orderBy(desc("count"))
    .limit(1)
).show()

println("severity mode:")
(
  df_feature.groupBy("severity")
    .count()
    .orderBy(desc("count"))
    .limit(1)
).show()

// ---------- Stddev ----------
println("=== Stddev ===")

(
  df_feature.select(
    stddev("injured").alias("std_injured"),
    stddev("killed").alias("std_killed"),
    stddev("severity").alias("std_severity")
  )
).show()

// ==================================================
// 7. Write Clean Data to HDFS
// ==================================================

(
  df_feature.write
    .mode("overwrite")
    .parquet("hdfs:///user/yz10488_nyu_edu/crashes_hw7")
)

println("=== HW7 Data Written ===")

// 8. Grant Access to Data
// hdfs dfs -setfacl -R -m user:adm209_nyu_edu:r-x /user/yz10488_nyu_edu/crashes_hw7
// hdfs dfs -setfacl -R -m user:pd2672_nyu_edu:r-x /user/yz10488_nyu_edu/crashes_hw7
// hdfs dfs -getfacl /user/yz10488_nyu_edu/crashes_hw7