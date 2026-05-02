// OptionalExploration.scala
// Additional data exploration for profiling and validation

import org.apache.spark.sql.functions._

// 1. Load dataset
val df = (
  spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv("hdfs:///user/yz10488_nyu_edu/crashes.csv")
)

println("=== Preview ===")
df.show(5)

// --------------------------------------------------
// 2. Rename columns
val df2 = (
  df
    .withColumnRenamed("CRASH DATE", "crash_date")
    .withColumnRenamed("CRASH TIME", "crash_time")
    .withColumnRenamed("BOROUGH", "borough")
    .withColumnRenamed("ZIP CODE", "zip_code")
    .withColumnRenamed("LATITUDE", "latitude")
    .withColumnRenamed("LONGITUDE", "longitude")
    .withColumnRenamed("NUMBER OF PERSONS INJURED", "number_of_persons_injured")
    .withColumnRenamed("NUMBER OF PERSONS KILLED", "number_of_persons_killed")
    .withColumn(
      "number_of_persons_injured",
      $"number_of_persons_injured".cast("int")
    )
)

println("=== Schema After Rename ===")
df2.printSchema()

// --------------------------------------------------
// 3. NULL value analysis
println("=== NULL Count per Column ===")
(
  df2.select(
    count(when($"borough".isNull, 1)).alias("borough_null"),
    count(when($"zip_code".isNull, 1)).alias("zip_null"),
    count(when($"latitude".isNull, 1)).alias("latitude_null"),
    count(when($"longitude".isNull, 1)).alias("longitude_null"),
    count(when($"number_of_persons_injured".isNull, 1)).alias("injured_null"),
    count(when($"number_of_persons_killed".isNull, 1)).alias("killed_null")
  )
).show()

// --------------------------------------------------
// 4. Numeric range check
println("=== Min / Max Values ===")
(
  df2.select(
    min("number_of_persons_injured").alias("min_injured"),
    max("number_of_persons_injured").alias("max_injured"),
    min("number_of_persons_killed").alias("min_killed"),
    max("number_of_persons_killed").alias("max_killed")
  )
).show()

// --------------------------------------------------
// 5. Distribution by borough
println("=== Crash Count by Borough ===")
(
  df2.groupBy("borough")
    .count()
    .orderBy(desc("count"))
).show(false)

// --------------------------------------------------
// 6. Time distribution
println("=== Crash Count by Hour ===")
val dfWithHour = (
  df2.withColumn(
    "hour",
    split($"crash_time", ":")(0)
  )
)
(
  dfWithHour.groupBy("hour")
    .count()
    .orderBy("hour")
).show(false)

// --------------------------------------------------
// 7. Distinct checks
println("=== Distinct VEHICLE TYPE CODE 1 ===")
(
  df2.select("VEHICLE TYPE CODE 1").distinct()
).show(false)