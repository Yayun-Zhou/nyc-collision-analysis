// Verify: what proportion of NULL-borough records are bridge/expressway related?
// Extended keywords — adding abbreviations missed in first pass:
// PKWY (parkway), EXPY/EXPWY (expressway), BLVD (boulevard), 
// DRIVE (FDR Drive etc.)
val bridge_keywords = Seq(
  "BRIDGE", "EXPRESSWAY", "EXPWY", "EXPY",
  "PARKWAY", "PKWY", "TUNNEL", "TURNPIKE",
  "HIGHWAY", "BLVD", "DRIVE"
)
val bridge_pattern = bridge_keywords.mkString("|")

(
  df_p
    .filter($"borough".isNull || $"borough" === "")
    .agg(
      count("*").alias("total_null_borough"),
      sum(when(
        upper($"on_street_name").rlike(bridge_pattern), 1
      ).otherwise(0)).alias("road_matched"),
      round(sum(when(
        upper($"on_street_name").rlike(bridge_pattern), 1
      ).otherwise(0)) / count("*") * 100, 2).alias("pct_road_matched"),
      sum(when(
        $"on_street_name".isNull || $"on_street_name" === "", 1
      ).otherwise(0)).alias("no_street_at_all"),
      round(sum(when(
        $"on_street_name".isNull || $"on_street_name" === "", 1
      ).otherwise(0)) / count("*") * 100, 2).alias("pct_no_street")
    )
).show()

// Analyze records with missing borough to assess whether location 
// information (street name or coordinates) is still available or completely absent
(
  df_p
    .filter($"borough".isNull || $"borough" === "")
    .agg(
      count("*").alias("total"),
      sum(when($"on_street_name".isNotNull && $"on_street_name" =!= "", 1).otherwise(0)).alias("has_street"),
      sum(when($"latitude".isNotNull && $"latitude" =!= "0", 1).otherwise(0)).alias("has_coords"),
      sum(when(
        ($"on_street_name".isNull || $"on_street_name" === "") &&
        ($"latitude".isNull || $"latitude" === "0"), 1).otherwise(0)).alias("no_location_at_all"),
      round(sum(when(
        ($"on_street_name".isNull || $"on_street_name" === "") &&
        ($"latitude".isNull || $"latitude" === "0"), 1).otherwise(0)) / count("*") * 100, 2).alias("pct_no_location")
    )
).show()

// The yearly trend of missing boroughs
(
  df_p
    .filter($"borough".isNull || $"borough" === "")
    .withColumn("year", year(to_date($"crash_date", "MM/dd/yyyy")))
    .groupBy("year")
    .agg(
      count("*").alias("null_borough_count")
    )
    .join(
      df_p
        .withColumn("year", year(to_date($"crash_date", "MM/dd/yyyy")))
        .groupBy("year")
        .agg(count("*").alias("total_count")),
      "year"
    )
    .withColumn("pct_null_in_year",
      round($"null_borough_count" / $"total_count" * 100, 2))
    .orderBy("year")
).show()

// The top 20 streets among records with missing borough but valid street names
(
  df_p
    .filter(($"borough".isNull || $"borough" === "") &&
            !upper($"on_street_name").rlike(bridge_pattern))
    .filter($"on_street_name".isNotNull && $"on_street_name" =!= "")
    .groupBy("on_street_name")
    .count()
    .orderBy(desc("count"))
).show(20, truncate = false)