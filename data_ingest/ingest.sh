#!/bin/bash
# ============================================================
# DATA INGESTION
# Dataset: NYC Motor Vehicle Collisions - Crashes
# Source:  NYC Open Data
# Link:    https://data.cityofnewyork.us/Public-Safety/Motor-Vehicle-Collisions-Crashes/h9gi-nx95
# Size:    ~2.25M rows, 29 columns, ~564MB uncompressed
# ============================================================

# Step 1: Download CSV from NYC Open Data (locally)
# Manually downloaded "Motor_Vehicle_Collisions_-_Crashes.csv" from the above link

# Step 2: Compress CSV locally to reduce transfer size
# gzip crashes.csv
# Result: crashes.csv.gz (significantly smaller than 564MB)

# Step 3: Upload compressed file to Dataproc 

# Step 4: Decompress on Dataproc
# gunzip crashes.csv.gz

# Step 5: Upload raw CSV from Dataproc local filesystem to HDFS
hdfs dfs -put crashes.csv /user/yz10488_nyu_edu/crashes.csv

# Step 6: Verify upload
hdfs dfs -ls /user/yz10488_nyu_edu/crashes.csv
hdfs dfs -du -h /user/yz10488_nyu_edu/crashes.csv

# Step 7: Grant read access to graders
hdfs dfs -setfacl -R -m user:adm209_nyu_edu:r-x /user/yz10488_nyu_edu/crashes.csv
hdfs dfs -setfacl -R -m user:pd2672_nyu_edu:r-x /user/yz10488_nyu_edu/crashes.csv

# ============================================================
# Final data locations on HDFS:
# Raw CSV:      hdfs:///user/yz10488_nyu_edu/crashes.csv
# Cleaned data: hdfs:///user/yz10488_nyu_edu/crashes_final
#               (Parquet format, partitioned by borough)
# ============================================================