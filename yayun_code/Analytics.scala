import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window

// ============================================================
// ANALYTICS CODE
// Prerequisite: Run CleaningETL.scala first
// Input:  hdfs:///user/yz10488_nyu_edu/crashes_final (Parquet)
// Output: printed results - screenshot each section
//
// Borough categories in this dataset:
//   - 5 valid boroughs: BROOKLYN, QUEENS, MANHATTAN, BRONX,
//     STATEN ISLAND — used in all analyses
//   - INTER-BOROUGH: crashes on highways/bridges crossing borough
//     boundaries — analyzed separately in Analysis C
//   - UNKNOWN: remaining null-borough records — used in temporal
//     and factor analyses only, excluded from borough/intersection
// ============================================================

// Step 1: Load cleaned Parquet data
// SCALABILITY: Parquet columnar format means only columns referenced
//   in each query are read from disk - unreferenced columns skipped
// SCALABILITY: cache() persists the DataFrame in memory across all
//   queries below, avoiding repeated HDFS reads per aggregation
val df = (
  spark.read
    .parquet("hdfs:///user/yz10488_nyu_edu/crashes_final")
)
df.cache()
println(s"[ANA] Loaded ${df.count()} cleaned records")

// Reusable filtered DataFrames
// SCALABILITY: define once, reuse across multiple analyses
//   to avoid repeating the same filter logic

// Only the 5 valid boroughs — used for borough-level analyses
val df_valid_borough = df.filter(
  $"borough".isin("BROOKLYN","QUEENS","MANHATTAN","BRONX","STATEN ISLAND")
)

// Exclude UNKNOWN only — used for intersection analysis
// INTER-BOROUGH records have street names and valid intersection
// keys, so they participate in global intersection ranking
val df_no_unknown = df.filter($"borough" =!= "UNKNOWN")

// ============================================================
// ANALYSIS A1: Year-over-year collision trend (all records)
// Research question: Did NYC collision frequency and fatality
// counts change over time?
// Domain context: NYC launched Vision Zero in 2014, targeting
// zero traffic fatalities. A declining trend in total_killed
// would confirm policy effectiveness at the city level.
// ============================================================

println("=== [A1] Year-over-year collision and fatality trend ===")
(
  df
    .groupBy("crash_year")
    .agg(
      count("*").alias("total_crashes"),
      sum("killed").alias("total_killed"),
      sum("injured").alias("total_injured"),
      round(avg("severity"), 4).alias("avg_severity"),
      // fatality rate: deaths per 1000 crashes
      round(sum("killed") / count("*") * 1000, 4)
        .alias("fatality_rate_per_1000")
    )
    .orderBy("crash_year")
).show()

// ============================================================
// ANALYSIS A2: Vision Zero effect by borough (per year)
// Non-obvious insight: Vision Zero may have benefited some
// boroughs significantly more than others — a potential
// Environmental Justice finding if lower-income boroughs
// (Bronx, Brooklyn) show less improvement than wealthier ones
// (Manhattan).
// ============================================================

println("=== [A2] Fatality rate by borough and year ===")
(
  df_valid_borough
    .groupBy("crash_year", "borough")
    .agg(
      count("*").alias("total_crashes"),
      sum("killed").alias("total_killed"),
      round(sum("killed") / count("*") * 1000, 4)
        .alias("fatality_rate_per_1000")
    )
    .orderBy("borough", "crash_year")
).show(100)

// ============================================================
// ANALYSIS B: Borough risk ranking (5 valid boroughs only)
// Dual ranking: absolute vs population-normalized
// Non-obvious insight: Brooklyn has the most crashes in absolute
// terms (largest population) but per-100k ranking may reveal
// a different borough is most hazardous per resident.
// SCALABILITY: broadcast() sends the small population table
//   (5 rows) to all worker nodes, eliminating a shuffle join
// SCALABILITY: cache df_borough — B1 and B2 both scan it,
//   without cache the groupBy + broadcast join runs twice
// ============================================================

val borough_pop = Seq(
  ("BROOKLYN",      2736074),
  ("QUEENS",        2405464),
  ("MANHATTAN",     1694251),
  ("BRONX",         1472654),
  ("STATEN ISLAND",  495747)
).toDF("borough", "population")

val df_borough = (
  df_valid_borough
    .groupBy("borough")
    .agg(
      count("*").alias("total_crashes"),
      sum("severity").alias("total_severity"),
      sum("killed").alias("total_killed"),
      round(avg("severity"), 4).alias("avg_severity")
    )
    .join(broadcast(borough_pop), "borough")
    .withColumn("crashes_per_100k",
      round($"total_crashes" / $"population" * 100000, 2))
    .withColumn("severity_per_100k",
      round($"total_severity" / $"population" * 100000, 2))
)
df_borough.cache()
df_borough.count()

println("=== [B1] Borough risk: absolute ranking ===")
(df_borough.orderBy($"total_crashes".desc)).show()

println("=== [B2] Borough risk: population-normalized ranking ===")
(df_borough.orderBy($"severity_per_100k".desc)).show()

df_borough.unpersist()

// ============================================================
// ANALYSIS C: INTER-BOROUGH analysis (highways and bridges)
// Research question: How does crash severity on inter-borough
// highways compare to city streets?
// This category was previously invisible in borough-level
// analyses — represents 9.27% of all records (208,800 crashes)
// ============================================================

println("=== [C1] INTER-BOROUGH overall severity vs city boroughs ===")
(
  df
    .filter($"borough".isin(
      "BROOKLYN","QUEENS","MANHATTAN","BRONX",
      "STATEN ISLAND","INTER-BOROUGH"))
    .groupBy("borough")
    .agg(
      count("*").alias("total_crashes"),
      sum("killed").alias("total_killed"),
      round(avg("severity"), 4).alias("avg_severity"),
      round(sum("killed") / count("*") * 1000, 4)
        .alias("fatality_rate_per_1000")
    )
    .orderBy($"avg_severity".desc)
).show()

println("=== [C2] INTER-BOROUGH crash distribution by time period ===")
(
  df
    .filter($"borough" === "INTER-BOROUGH")
    .groupBy("time_period")
    .agg(
      count("*").alias("total_crashes"),
      round(avg("severity"), 4).alias("avg_severity"),
      sum("killed").alias("total_killed")
    )
    .orderBy($"avg_severity".desc)
).show()

// ============================================================
// ANALYSIS D: Temporal risk by hour and time period
// Uses ALL records including UNKNOWN and INTER-BOROUGH —
// time of crash is independent of borough classification
// Dual analysis: all crashes vs casualty-only crashes
// Non-obvious insight: the hour with most crashes is NOT
// necessarily the most dangerous hour. Evening rush has high
// crash counts from high traffic volume, but overnight crashes
// may show higher avg_severity because higher speeds produce
// more severe impacts when collisions occur.
// ============================================================

println("=== [D1] Hourly risk - ALL crashes (including zero-casualty) ===")
(
  df
    .groupBy("crash_hour", "time_period")
    .agg(
      count("*").alias("total_crashes"),
      round(avg("severity"), 4).alias("avg_severity_all"),
      sum("killed").alias("total_killed")
    )
    .orderBy("crash_hour")
).show(24)

// Casualty-only subset: removes zero-severity noise so avg_severity
// reflects true mean when a crash actually causes harm
println("=== [D2] Hourly risk - CASUALTY-ONLY crashes ===")
(
  df
    .filter($"has_any_casualty" === 1)
    .groupBy("crash_hour", "time_period")
    .agg(
      count("*").alias("casualty_crashes"),
      round(avg("severity"), 4).alias("avg_severity_casualty")
    )
    .orderBy("crash_hour")
).show(24)

// ============================================================
// ANALYSIS E: Contributing factor analysis (wide-to-long)
// Uses ALL records — factor analysis does not require borough
// CHALLENGE: raw data stores up to 5 contributing factors per
//   crash in separate columns (factor_1 through factor_5).
//   Grouping on any single column misses factors in other columns.
//   Example: "FAILURE TO YIELD" in factor_2 is completely
//   invisible to a groupBy("factor_1") query.
// Solution (wide-to-long / unpivot): union all 5 columns into
//   one "factor" column so every factor appears in the same
//   column and can be aggregated correctly across all vehicles.
// SCALABILITY: union is a narrow transformation requiring no
//   shuffle — each partition is processed independently
// SCALABILITY: cache df_long since E1 and E2 both aggregate
//   over it — without cache the union + filter chain runs twice
// Non-obvious insight: the most FREQUENT factor is not the most
//   DANGEROUS — compare E1 (by avg_severity) vs E2 (by occurrence)
// ============================================================

val factor_cols = Seq(
  "factor_1","factor_2","factor_3","factor_4","factor_5"
)

val df_long = (
  factor_cols.map { c =>
    df.select(
      col(c).alias("factor"),
      col("severity"),
      col("killed"),
      col("borough")
    )
  }.reduce(_ union _)
  .filter($"factor".isNotNull)
  .filter(trim($"factor") =!= "")
  .filter(upper(trim($"factor")) =!= "UNSPECIFIED")
)
df_long.cache()
df_long.count()

println("=== [E1] Contributing factors ranked by avg_severity ===")
(
  df_long
    .groupBy("factor")
    .agg(
      count("*").alias("occurrence"),
      round(avg("severity"), 4).alias("avg_severity"),
      sum("killed").alias("total_killed")
    )
    .orderBy($"avg_severity".desc)
).show(20, truncate = false)

println("=== [E2] Contributing factors ranked by occurrence ===")
(
  df_long
    .groupBy("factor")
    .agg(
      count("*").alias("occurrence"),
      round(avg("severity"), 4).alias("avg_severity"),
      sum("killed").alias("total_killed")
    )
    .orderBy($"occurrence".desc)
).show(20, truncate = false)

df_long.unpersist()

// ============================================================
// ANALYSIS F: Intersection risk ranking
// Uses df_no_unknown (excludes UNKNOWN, keeps INTER-BOROUGH)
// INTER-BOROUGH records with valid intersection keys participate
// in global top 20 but not in per-borough top 5
// SCALABILITY: Window partitioned by borough operates on already
//   borough-partitioned Parquet files, minimizing data movement
// SCALABILITY: HAVING count >= 5 filters low-frequency
//   intersections early, reducing data passed to Window sort
// SCALABILITY: cache df_intersection since F1 and F2 both
//   scan it — groupBy + Window computed only once
// ============================================================

val window_borough = (
  Window.partitionBy("borough").orderBy($"total_severity".desc)
)

val df_intersection = (
  df_no_unknown
    .filter($"intersection_key".isNotNull)
    .groupBy("intersection_key", "borough")
    .agg(
      count("*").alias("total_crashes"),
      sum("severity").alias("total_severity"),
      sum("killed").alias("total_killed"),
      round(avg("severity"), 4).alias("avg_severity")
    )
    .filter($"total_crashes" >= 5)
    .withColumn("borough_rank",
      row_number().over(window_borough))
)
df_intersection.cache()
df_intersection.count()

println("=== [F1] Top 20 most dangerous intersections (global) ===")
(
  df_intersection
    .orderBy($"total_severity".desc)
    .show(20, truncate = false)
)

// Per-borough top 5: only 5 valid boroughs, exclude INTER-BOROUGH
println("=== [F2] Top 5 dangerous intersections per borough ===")
(
  df_intersection
    .filter($"borough".isin(
      "BROOKLYN","QUEENS","MANHATTAN","BRONX","STATEN ISLAND"))
    .filter($"borough_rank" <= 5)
    .orderBy("borough", "borough_rank")
    .show(30, truncate = false)
)

df_intersection.unpersist()

// ============================================================
// GOODNESS CHECK G1: Severity metric internal consistency
// If severity = 3*killed + injured is well-designed, then
// has_fatality group must have significantly higher avg_severity
// than injury_only group, validating the 3x weight choice.
// ============================================================

println("=== [G1] Sanity check: avg_severity by crash type ===")
(
  df
    .groupBy(
      when($"killed" > 0, "has_fatality")
      .otherwise("injury_only").alias("crash_type")
    )
    .agg(
      count("*").alias("count"),
      round(avg("severity"), 4).alias("avg_severity")
    )
).show()

// ============================================================
// GOODNESS CHECK G2: 2026 data validates historical patterns
// Uses only 5 valid boroughs for clean comparison
// If borough risk rankings from 2021-2025 hold in early 2026,
// the patterns reflect structural road conditions rather than
// year-specific anomalies, supporting result generalizability.
// SCALABILITY: cache df_hist since G2 and G3 both use it.
// Using df_hist (2021-2025 complete years only) for G3 monthly
// trend avoids skewing monthly averages with 2026 partial-year
// data (only Jan-Mar available), which would make those months
// appear artificially lower in crash counts.
// ============================================================

val df_hist = (
  df_valid_borough.filter($"crash_year" <= 2025)
)
val df_2026 = (
  df_valid_borough.filter($"crash_year" === 2026)
)
df_hist.cache()
df_hist.count()

println("=== [G2] Borough severity ranking 2021-2025 (training) ===")
(
  df_hist
    .filter($"crash_year" >= 2021)
    .groupBy("borough")
    .agg(round(avg("severity"), 4).alias("avg_sev"))
    .orderBy($"avg_sev".desc)
).show()

println("=== [G2] Borough severity ranking 2026 Jan-Mar (validation) ===")
(
  df_2026
    .groupBy("borough")
    .agg(round(avg("severity"), 4).alias("avg_sev"))
    .orderBy($"avg_sev".desc)
).show()

// ============================================================
// GOODNESS CHECK G3: Monthly trend (seasonality proxy)
// Uses df_hist (complete years 2021-2025 only)
// Expected: winter months (12, 1, 2) show higher avg_severity
// due to ice/reduced visibility. If confirmed, consistent with
// Wang & Zhang (2017) which found environmental factors
// significantly affect crash severity.
// ============================================================

println("=== [G3] Monthly avg_severity trend (2021-2025) ===")
(
  df_hist
    .groupBy("crash_month")
    .agg(
      count("*").alias("total_crashes"),
      round(avg("severity"), 4).alias("avg_severity")
    )
    .orderBy("crash_month")
).show(12)

df_hist.unpersist()

// ============================================================
// ETHICAL CHECK: Missing data rate by borough
// Tests whether data collection quality is uniform across
// boroughs. Systematic gaps in certain boroughs mean their
// intersection rankings are under-counted — a form of
// algorithmic bias. 
// ============================================================

println("=== [ETH] Missing intersection key rate by borough ===")
(
  df_valid_borough
    .groupBy("borough")
    .agg(
      count("*").alias("total"),
      sum(when($"intersection_key".isNull, 1).otherwise(0))
        .alias("missing_intersection"),
      sum(when($"intersection_key".isNotNull, 1).otherwise(0))
        .alias("with_intersection")
    )
    .withColumn("pct_missing_intersection",
      round($"missing_intersection" / $"total" * 100, 2))
    .withColumn("pct_intersection_coverage",
      round($"with_intersection" / $"total" * 100, 2))
    .orderBy($"pct_missing_intersection".desc)
).show()

// ============================================================
// STRESS TEST: Run borough-level query on 10%, 50%, 100% data
// Demonstrates Spark scaling behavior on distributed cluster.
// Screenshot the three elapsed time outputs for Scalability slide.
// ============================================================

println("=== [STRESS] Scalability test across data fractions ===")
(
  Seq(0.1, 0.5, 1.0).foreach { fraction =>
    val df_sample = (
      if (fraction == 1.0) df
      else df.sample(fraction, seed = 42)
    )
    val t0 = System.currentTimeMillis()
    df_sample
      .groupBy("borough")
      .agg(
        count("*").alias("total_crashes"),
        round(avg("severity"), 4).alias("avg_severity")
      )
      .show()
    val t1 = System.currentTimeMillis()
    println(f"[STRESS] fraction=$fraction%.1f | time=${t1 - t0}ms")
  }
)

df.unpersist()
println("[ANA] Analytics complete.")