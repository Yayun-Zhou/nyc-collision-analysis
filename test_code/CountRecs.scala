// CountRecs.scala

// spark-shell --deploy-mode client

import org.apache.spark.sql.functions._

// 1. Load dataset from HDFS
val df = spark.read
  .option("header", "true")
  .option("inferSchema", "true")
  .csv("hdfs:///user/yz10488_nyu_edu/crashes.csv")

println("=== Preview of Data ===")
df.show(5)
df.printSchema()

// 2. Rename columns + cast types (only for columns used in analysis)
val df2 = (
  df
    .withColumnRenamed("CRASH DATE", "crash_date")
    .withColumnRenamed("CRASH TIME", "crash_time")
    .withColumnRenamed("BOROUGH", "borough")
    .withColumnRenamed("ZIP CODE", "zip_code")
    .withColumnRenamed("NUMBER OF PERSONS INJURED", "number_of_persons_injured")
    .withColumnRenamed("NUMBER OF PERSONS KILLED", "number_of_persons_killed")
    .withColumn(
      "number_of_persons_injured",
      $"number_of_persons_injured".cast("int")
    )
)

println("=== Cleaned Schema ===")
df2.printSchema()

// 3. Count total number of records using DataFrame API
println("=== Total Record Count using df.count() ===")
val totalCount = df2.count()
println(totalCount)

// 4. Count total number of records using RDD map + reduce
println("=== Total Record Count using map() ===")
val mapCount = df2.rdd.map(_ => 1).reduce(_ + _)
println(mapCount)

// 5. Find distinct values for columns used in analysis

println("=== Distinct values: BOROUGH ===")
df2.select("borough").distinct().show(false)

println("=== Distinct values: ZIP CODE ===")
df2.select("zip_code").distinct().show(false)

println("=== Distinct values: CRASH TIME ===")
df2.select("crash_time").distinct().show(false)

println("=== Distinct values: CRASH DATE ===")
df2.select("crash_date").distinct().show(false)

println("=== Distinct values: NUMBER OF PERSONS INJURED ===")
df2.select("number_of_persons_injured").distinct().show(false)

println("=== Distinct values: NUMBER OF PERSONS KILLED ===")
df2.select("number_of_persons_killed").distinct().show(false)