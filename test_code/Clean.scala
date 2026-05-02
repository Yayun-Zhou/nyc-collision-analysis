// Clean.scala

import org.apache.spark.sql.functions._

// 1. Load dataset
val df = spark.read
  .option("header", "true")
  .option("inferSchema", "true")
  .csv("hdfs:///user/yz10488_nyu_edu/crashes.csv")

println("=== Original Data Preview ===")
df.show(5)

println("=== Original Schema ===")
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
    .withColumn(
      "number_of_persons_killed",
      $"number_of_persons_killed".cast("int")
    )
)
println("=== After Renaming and Type Casting ===")
df2.printSchema()

// 3. Select useful columns
val selected = (
  df2.select(
    "crash_date",
    "crash_time",
    "borough",
    "zip_code",
    "number_of_persons_injured",
    "number_of_persons_killed"
  )
)
println("=== After Column Selection ===")
selected.show(5)

// 4. Remove NULL + invalid values
val filtered = (
  selected
    .filter($"crash_date".isNotNull)
    .filter($"crash_time".isNotNull)
    .filter($"borough".isNotNull)
    .filter($"borough" =!= "0")
)
println("=== After Cleaning NULL + Invalid Values ===")
filtered.show(5)

// 5. Add severity column
val cleaned = (
  filtered.withColumn(
    "severity",
    coalesce($"number_of_persons_killed", lit(0)) * 3 +
    coalesce($"number_of_persons_injured", lit(0))
  )
)
println("=== After Adding Severity Column ===")
cleaned.show(5)

// 6. Write to HDFS (final output)
cleaned.write.mode("overwrite").parquet("hdfs:///user/yz10488_nyu_edu/crashes_cleaned")
println("=== Data written to HDFS: crashes_cleaned ===")