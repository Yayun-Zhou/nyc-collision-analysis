# Spatiotemporal Analysis of Traffic Collision Risk in New York City

**Student:** Yayun Zhou (yz10488)  
**Course:** Big Data — NYU Dataproc  
**Platform:** NYU Dataproc 
**Date:** April 21 2026

---

## Project Overview

This project analyzes 2,252,584 NYC Motor Vehicle Collision records (2012–2026) from the NYPD via NYC Open Data. Using Apache Spark and Hive on NYU's Dataproc cluster, the project identifies spatial and temporal patterns of crash risk across NYC boroughs, intersections, and time periods, and find out some important contributing factors.

**Research Question:** Which locations and time periods in NYC exhibit the highest risk of severe traffic collisions, and has the Vision Zero policy (launched 2014) been effective?

---

## Input Data

### Raw Data Location on HDFS
```
hdfs:///user/yz10488_nyu_edu/crashes.csv
```

### Cleaned / Processed Data Location on HDFS
```
hdfs:///user/yz10488_nyu_edu/crashes_final
(Parquet format, partitioned by borough)
```

### Hive Table
```
Database: crashes_final_db
Table:     crashes_final_db.crashes_final
```

### Access
Read access has been granted to graders:
```bash
hdfs dfs -setfacl -R -m user:adm209_nyu_edu:r-x /user/yz10488_nyu_edu/crashes.csv
hdfs dfs -setfacl -R -m user:adm209_nyu_edu:r-x /user/yz10488_nyu_edu/crashes_final
hdfs dfs -setfacl -R -m user:pd2672_nyu_edu:r-x /user/yz10488_nyu_edu/crashes.csv
hdfs dfs -setfacl -R -m user:pd2672_nyu_edu:r-x /user/yz10488_nyu_edu/crashes_final
```

### Data Source
- **Name:** NYC Motor Vehicle Collisions — Crashes
- **Provider:** NYC Open Data (NYPD)
- **Link:** https://data.cityofnewyork.us/Public-Safety/Motor-Vehicle-Collisions-Crashes/h9gi-nx95
- **Size:** ~500MB uncompressed CSV, 2,252,584 rows, 29 columns

---

## Directory Structure

```
YayunZhou_Code/
├── README.md                          
├── data_ingest/
│   └── ingest.sh                      
├── profiling_code/
│   ├── Profiling.scala            
│   └── Profiling_explore.scala    
├── etl_code/
│   └── CleaningETL.scala          
├── yayun_code/
│   ├── Analytics.scala                            
│   └── HiveQueries.sql                
├── test_code/
│   └── Profiling_explore.scala        
└── screenshots/
    ├── 01_profiling/                  
    ├── 02_etl/                        
    ├── 03_analytics/                  
    └── 04_hive/                       
```


Notes: the comments of code are written before running the code, so these are just expectation of findings. Actual findings are documented in the screenshots folder.

---

## How to Run — Step by Step

> All code must be run on NYU Dataproc. Steps must be executed in order.

### Prerequisites
- SSH into NYU Dataproc master node
- Raw CSV must be at `hdfs:///user/yz10488_nyu_edu/crashes.csv`
  (see `data_ingest/ingest.sh` for upload instructions)

---

### Step 1: Data Ingestion

See `data_ingest/ingest.sh` for full instructions. Summary:

```bash
# Decompress and upload CSV to HDFS
gunzip crashes.csv.gz
hdfs dfs -put crashes.csv /user/yz10488_nyu_edu/crashes.csv
hdfs dfs -ls /user/yz10488_nyu_edu/crashes.csv
```

**Output:** `hdfs:///user/yz10488_nyu_edu/crashes.csv`

---

### Step 2: Profiling

Run profiling BEFORE ETL to understand data quality.

```bash
spark-shell --master yarn --deploy-mode client
```

Then paste the following code to run the profiling analysis:
Profiling.scala

Additional borough null investigation (run after Profiling.scala,
df_p must still be in scope)
: Profiling_explore.scala


**Output:** Printed statistics only. No files written to HDFS.  
**Key findings documented in:** `screenshots/01_profiling/`

---

### Step 3: ETL / Cleaning

```bash
spark-shell --master yarn --deploy-mode client
```

Then paste the following code to run the ETL process:

```bash
etl_code/CleaningETL.scala
```

**What it does:**
1. Loads raw CSV using explicit StructType schema (29 fields)
2. Renames all columns needed for downstream analysis
3. Extracts crash_hour (integer) from crash_time string
4. Classifies NULL boroughs as INTER-BOROUGH (highway/bridge) or UNKNOWN
5. Applies filters — removes only 41 invalid records (0.00% loss rate)
6. Engineers features: severity, has_any_casualty, time_period, intersection_key
7. Writes Parquet output partitioned by borough

**Output:** `hdfs:///user/yz10488_nyu_edu/crashes_final` (Parquet, partitioned by borough)  
**Screenshots:** `screenshots/02_etl/`

---

### Step 4: Analytics

```bash
spark-shell --master yarn --deploy-mode client
```

Then paste the following code to run the analytics:

```bash
yayun_code/Analytics.scala
```

**Analyses performed:**
| Section | Description |
|---------|-------------|
| A1 | Year-over-year collision and fatality trend (Vision Zero evaluation) |
| A2 | Fatality rate by borough and year (Vision Zero uneven effects) |
| B1/B2 | Borough risk ranking — absolute and population-normalized |
| C1/C2 | INTER-BOROUGH (highway/bridge) severity vs city boroughs |
| D1/D2 | Hourly and time-period risk — all crashes vs casualty-only |
| E1/E2 | Contributing factor analysis — wide-to-long transform |
| F1/F2 | Intersection risk ranking — global top 20 and top 5 per borough |
| G1 | Severity metric sanity check |
| G2 | 2026 holdout validation of historical borough rankings |
| G3 | Monthly severity trend (seasonality check) |
| ETH | Ethical audit — missing intersection key rate by borough |
| STRESS | Scalability stress test — 10%, 50%, 100% data fractions |

**Output:** Printed results only. Screenshot each section output.  
**Screenshots:** `screenshots/03_analytics/`

---

### Step 5: Hive

```bash
hive -f yayun_code/HiveQueries.sql
```

**What it does:**
1. Creates external Hive database `crashes_final_db` pointing to HDFS Parquet
2. Runs `MSCK REPAIR TABLE` to register Spark-written partitions
3. Verifies record counts match Spark output
4. Runs verification queries for A, B, C, D, E, F, and ETH analyses
5. All results should match Spark output exactly (cross-tool validation)

**Output:** Printed SQL query results.  
**Screenshots:** `screenshots/04_hive/`

---

## Where to Find Results

| Analysis | Where to find output |
|----------|---------------------|
| Profiling null rates | `screenshots/01_profiling` |
| Borough distribution | `screenshots/01_profiling` |
| ETL borough classification | `screenshots/02_etl` |
| Data loss rate | `screenshots/02_etl` |
| Vision Zero trend (A1) | `screenshots/03_analytics` |
| Borough risk (B1/B2) | `screenshots/03_analytics` |
| INTER-BOROUGH (C) | `screenshots/03_analytics` |
| Hourly risk (D1/D2) | `screenshots/03_analytics` |
| Factor analysis (E) | `screenshots/03_analytics` |
| Intersection ranking (F) | `screenshots/03_analytics` |
| Goodness checks (G1-G3) | `screenshots/03_analytics` |
| Stress test | `screenshots/03_analytics` |
| Hive verification | `screenshots/04_hive/` |

---

## Scalability Optimizations

The following optimizations were applied throughout the codebase:

| Location | Optimization | Effect |
|----------|-------------|--------|
| Profiling.scala | `cache()` df_p, combined single-pass `agg()` | 5 scans to 1 |
| CleaningETL.scala | Explicit schema (no inferSchema scan) | Faster load |
| CleaningETL.scala | Single `agg()` for all drop counts | 4 scans to 1 |
| CleaningETL.scala | `partitionBy(borough)` on Parquet write | Partition pruning |
| Analytics.scala | `cache()` on df, df_borough, df_long, df_intersection, df_hist | Avoids repeated HDFS reads |
| Analytics.scala | `broadcast()` on 5-row population table | Eliminates shuffle join |
| Analytics.scala | Wide-to-long via `union` (narrow transform) | No shuffle required |
| EthicalAudit.scala | Combined ETH-1 and ETH-2 into single `groupBy` | 2 shuffles to 1 |

---

## Key Findings Summary

1. **COVID permanently reversed Vision Zero's progress** — 2024 fatality rate (2.93/1000) is the highest ever, despite 60% fewer crashes than peak years
2. **Bronx Paradox** — Bronx had the best fatality rate in NYC in 2019 (0.49/1000) but the worst post-COVID deterioration (+571%)
3. **Manhattan Paradox** — highest crash density but lowest severity; zero intersections in global top 20 (Safety in Numbers effect)
4. **INTER-BOROUGH roads are the most dangerous category** (avg_severity 0.47) — previously invisible because NYPD omits borough for highway/bridge crashes
5. **Peak crash hour may not be peak danger hour** — 16:00 has most crashes; 04:00 kills the most people
6. **Traffic Control Disregarded kills more than alcohol** (331 vs 127 deaths)
7. **Bronx has the highest missing intersection key rate (27.51%)** — systematic under-counting of the highest-risk borough

---

## References

Wang, Y., Zhang, W. (2017). Analysis of Roadway and Environmental Factors Affecting Traffic Crash Severities. *Transportation Research Procedia*, 25, 2119–2125. https://doi.org/10.1016/j.trpro.2017.05.407

Shaaban, K., & Ibrahim, M. (2021). Analysis and Identification of Contributing Factors of Traffic Crashes in New York City. Transportation Research Procedia, 55, 1696–1703. https://doi.org/10.1016/j.trpro.2021.07.161