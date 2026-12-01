
#### Zomato End-to-End Data Engineering Pipeline (Medallion Architecture)

#### Project Overview

An end-to-end big data engineering project built on *Databricks (Unity Catalog & Serverless Compute)* using *PySpark* and *Delta Lake*. This pipeline ingests raw Zomato Bangalore restaurant data (50,000+ records), cleans malformed strings, handles data quality edge cases, and produces business-ready aggregated Delta tables for visual analytics. 

#### Architecture Flow

Kaggle Dataset (CSV) ➔ VS Code (Local Inspection) ➔ Databricks Unity Catalog Volume (Bronze) ➔ PySpark Cleaning & Deduplication (Silver Delta Table) ➔ Business Aggregations (Gold Delta Table) ➔ Bar Chart Visualization 

#### Tech Stack

* *Cloud & Compute:* Databricks Free Edition (Serverless Compute)
* *Storage & Governance:* Unity Catalog Managed Volumes & Delta Lake (ACID Transactions)
* *Data Processing:* PySpark, Spark SQL
* *Local Development & Version Control:* VS Code, GitHub

#### Step-by-Step Implementation Guide

#### Phase 1: Local Setup & Data Inspection

1. Download the *Zomato Bangalore Restaurants* dataset (archive.zip) from Kaggle and extract zomato.csv (~500MB).
2. Open the project folder in *VS Code* instead of Excel/LibreOffice (since large multi-line review fields exceed spreadsheet cell character limits).
3. Initialize pipeline scripts (bronze_to_silver.py and silver_to_gold.py).

#### Phase 2: Databricks Medallion Storage Setup

1. Log into *Databricks* and navigate to *Catalog* (workspace).
2. Create a new schema named zomato_db.
3. Inside zomato_db, create three *Managed Volumes* representing the Medallion layers: 

  * bronze (Raw untouched data)
  * silver (Cleaned, standardized, deduplicated data)
  * gold (Aggregated business metrics)
4. Upload raw zomato.csv into /Volumes/workspace/zomato_db/bronze/.

### Phase 3: Raw ➔ Bronze Ingestion (raw_to_bronze.py)
1. Read raw zomato.csv from the bronze volume with multiLine=true and escape='"'.
2. Add audit columns (ingestion_timestamp, source_file) and save as a Delta table (workspace.zomato_db.bronze_zomato).


#### Phase 4: Bronze ➔ Silver Transformation (bronze_to_silver.py)

1. Read the multi-line CSV safely using .option("header", "true").option("multiLine", "true").option("escape", '"').
2. Standardize column names (restaurant_name, rating, votes, cost_for_two, dining_type, city).
3. Extract numeric ratings from strings like "4.1/5" using split(rate, '/').
4. Remove commas from cost strings (e.g., "1,200" ➔ 1200) and cast to integer.
5. Drop rows with missing critical keys (restaurant_name, location) and deduplicate records.
6. Write the cleaned dataset as an ACID-compliant Delta table (workspace.zomato_db.silver_zomato) and save to the silver volume.


### Phase 4 (Upgrade): Bronze ➔ Silver — V2 (Production Incremental Load)
1. Source Update: Read directly from the bronze_zomato Delta table instead of raw CSV.
2. **Data Quality (Quarantine):** Routed 21 null/invalid records into a dedicated quarantine_zomato error table instead of dropping them.
3. **Incremental Upsert (MERGE INTO):** Replaced full table overwrite with Delta MERGE INTO on (restaurant_name, location) to upsert 12,140 valid records incrementally.
   
#### Phase 5: Silver ➔ Gold Aggregation (silver_to_gold.py)

1. Read from the silver_zomato Delta table.
2. Group data by city and compute key business metrics: 

  * total_restaurants (Count)
  * avg_rating (Rounded to 2 decimals)
  * avg_cost_for_two (Rounded average dining cost)
  * total_votes (Sum of customer engagement)
3. Write the final output to workspace.zomato_db.gold_city_summary and save to the gold volume.

#### Phase 5: Visualization & Insights

1. Built an interactive *Bar Chart* directly on the Gold summary table (X-axis: city, Y-axis: total_restaurants).
2. Key insight: *BTM (1,432 restaurants), **Bannerghatta Road (1,046), and **Brigade Road (1,043)* lead in restaurant density, while Brigade Road commands a significantly higher average dining cost (₹698 for two).

#### Real-World Errors Faced & Troubleshooting Log

During development, several real-world dirty data and Spark SQL edge cases were encountered and resolved: 

#Error / IssueRoot CauseResolution
*1*
CAST_INVALID_INPUT during Silver writeThe raw rate column contained non-numeric strings like "NEW" and "-". Standard .cast("double") fails under Databricks ANSI mode.Replaced .cast() with *try_cast(... AS DOUBLE)* so invalid strings safely convert to NULL without breaking the pipeline.
*2*
INVALID_PARAMETER_VALUE.PATTERN / Syntax ErrorEscaping backslashes (\\\\.) inside regexp_extract caused Spark SQL pattern parsing errors.Replaced complex regex with a clean string split: *trim(split(rate, '/'))*.
*3*
No rows returned after cleaningIncluding cost_for_two inside .dropna(subset=[...]) filtered out the entire dataset when cost values were null.Restricted dropna() strictly to primary business keys: ["restaurant_name", "location"].
*4*
All avg_cost_for_two values showing null in GoldUsed single quotes 'approx_cost(for two people)' instead of backticks inside F.expr(), causing Spark SQL to treat the column name as a literal string.Switched to native PySpark column API: *F.regexp_replace(F.col("approx_cost(for two people)"), ",", "").try_cast("int")*.

#### Repository Structure

ASCII diagram

Download

Show Code


zomato_databricks_medallion/
├──raw_to_bronze.py       # Raw CSV ingestion with audit timestamps &  source metadata 
├── bronze_to_silver.py   # PySpark ingestion, data cleaning, schema standardization & Delta write
├── silver_to_gold.py     # Business aggregations & Gold Delta table creation
└── README.md             # End-to-end documentation, architecture & troubleshooting guide
